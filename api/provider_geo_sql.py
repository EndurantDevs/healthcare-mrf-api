# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Compose imported-field ordering into exact nearby-provider SQL."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from types import MappingProxyType
from typing import Any
from uuid import UUID

from sanic.exceptions import InvalidUsage
from sqlalchemy import BigInteger, bindparam, column, select, table, text

from api.custom_import_provider_sql import ProviderImportQuery, merge_native_params
from api.provider_geo_claims_sql import rewrite_projected_claims_clause
from api.provider_geo_import_sql import (
    COLLAPSED_GEO_RELATION,
    FilteredCollapseSpec,
    ImportPrefilterPlan,
    PrefilterSourceSpec,
    RawGeoCteSpec,
    raw_geo_output_columns,
    raw_geo_projection_sql,
    render_filtered_collapse_cte_sql,
    render_prefiltered_raw_geo_cte_sql,
    render_raw_geo_cte_sql,
    resolve_import_prefilter_plan,
    should_defer_geo_collapse,
)
from api.provider_geo_network_perf_sql import (
    COMBINED_NAME_PROBE_GATE_SQL,
    EligibleGeoScanRequest,
    combined_name_probe_ctes_sql,
    combined_name_probe_matched_npis_sql,
    combined_name_probe_spatial_gate_sql,
    combined_po_probed_evidence_prefilter,
    optimize_native_search_page_scan,
    optimize_network_geo_scan,
    render_isolated_deferred_count_sql,
    render_optimized_network_count_sql,
    resolve_eligible_geo_scan,
)
from api.provider_geo_office import (
    OfficeEligibleCteSpec,
    nearby_cursor_key_column,
    nearby_hydrated_office_columns,
    nearby_identity_column,
    nearby_office_member_tie_order,
    nearby_office_page_columns,
    nearby_projected_total_sql,
    render_office_eligible_cte_sql,
)
from api.provider_geo_scope_sql import (
    _MAX_FALLBACK_NAME_PROBE_NPIS,
    _MAX_NETWORK_NAME_PROBE_NPIS,
    PROJECTED_TOTAL_SQL,
    extract_probe_npis,
    fetch_unscoped_name_page,
    name_probe_cap,
    name_probe_sql,
    nearby_claims_code_filters,
    projected_full_join_count_sql,
    projected_full_join_eligible_cte,
    projected_full_join_page_sql,
    projected_full_join_raw_geo_cte,
    projected_knn_name_page_sql,
    projected_unscoped_name_count_sql,
    projected_unscoped_name_eligible_cte,
    projected_unscoped_name_page_sql,
    projected_unscoped_name_raw_geo_cte,
    search_scope_cte,
    unscoped_name_scope,
)
from api.provider_geo_search import nearest_first_pages
from api.provider_list_sql import _address_zip5_filter, _provider_list_connection, _provider_list_parameters
from db.tiger_models import Zip_zcta5

# Lockbox and PO-box-only ZIPs have no Census ZCTA; their points are mail drops, not practice locations.
EXACT_GEO_PRECISION_CLAUSE = (
    "\n                          AND COALESCE(a.address_precision, '') <> 'city_zip'"
    "\n                          AND (a.zip5 IS NULL OR a.zip5 IN "
    f"(SELECT zcta.zcta5ce FROM {Zip_zcta5.__table__.fullname} AS zcta))"
)
_IMPORT_RELATION = "custom_import_provider_relation"
_ORDER_IMPORT_RELATION = "custom_import_order_relation"
_NATIVE_GEO_RELATION = "native_eligible_geo"
_PRIMARY_SELECTED_GEO = "primary_selected_geo"
_PAGE_LIMIT_PARAMETER = "__custom_import_geo_page_limit"
_CURSOR_NPI_PARAMETER = "__custom_import_geo_cursor_npi"
_CURSOR_ADDRESS_KEY_PARAMETER = "__custom_import_geo_cursor_address_key"


def nearby_extra_clauses(
    filters: Sequence[str], plan_member_sql: str | None, plan_filter_position: int
) -> tuple[str, tuple[str, str] | None]:
    """Compose common predicates and the legacy page and cursor plan filters."""

    separator = "\n          AND "
    if plan_member_sql is None:
        return (separator + separator.join(filters) if filters else ""), None

    before, after = filters[:plan_filter_position], filters[plan_filter_position:]
    membership = f"a.npi IN ({plan_member_sql})"
    # OFFSET prevents flattening the probe into a join before distance ordering.
    legacy_membership = (
        f"EXISTS (SELECT 1 FROM ({plan_member_sql}) AS plan_members WHERE plan_members.npi = a.npi OFFSET 0)"
    )
    return (
        separator + separator.join((*before, membership, *after)),
        (
            separator + separator.join((*before, legacy_membership, *after)),
            separator + separator.join((*before, f"({membership}) IS TRUE", *after)),
        ),
    )


def normalize_state_filter(raw_value: Any) -> str | None:
    """Normalize the optional state constraint shared by provider location queries."""
    if raw_value in (None, "", "null"):
        return None
    state_value = str(raw_value).strip()
    if not state_value:
        return None
    if len(state_value) > 2:
        raise InvalidUsage("Parameter 'state' is too long (max 2 chars)")
    normalized = state_value.upper()
    if not re.fullmatch(r"[A-Z]{2}", normalized):
        raise InvalidUsage("Parameter 'state' must be a 2-letter code")
    return normalized


def canonical_zip_anchor_statement():
    """Resolve the first ZIP against the canonical relation, independent of search_path."""
    zip_table = Zip_zcta5.__table__
    return (
        select(zip_table.c.intptlat, zip_table.c.intptlon).where(zip_table.c.zcta5ce == bindparam("zip_code")).limit(1)
    )


@dataclass(frozen=True, slots=True)
class ImportedGeoStatements:
    """Exact count, optional anchor check, and page statements for one query."""

    count: Any
    page: Any
    anchor: Any | None
    parameters: Mapping[str, object]


@dataclass(frozen=True, slots=True)
class PoBboxPrefilter:
    """Index-only bounding-box key prefilter for retained-base provider-only geo scans."""

    physical_base_sql: str
    evidence_probe_sql: str
    confidence_predicate_sql: str | None = None
    evidence_relation_sql: str | None = None
    network_ids_expr_sql: str | None = None


@dataclass(frozen=True, slots=True)
class PoEvidencePrefilter:
    """NPI-first evidence prefilter for bounded retained-base provider-only geo scans."""

    evidence_npis_sql: str
    npi_lookup_predicate_sql: str
    npi_filter_sql: str = ""
    narrowed_cap: int | None = None
    raw_rows_sql: str | None = None
    raw_cap: int | None = None
    spatial_fallback_probe_sql: str | None = None


@dataclass(frozen=True, slots=True)
class NearbySqlQuery:
    """Trusted nearby-search fragments after request normalization."""

    taxonomy_conditions: str
    extra_clause: str
    ilike_clause: str
    use_taxonomy_filter: bool
    primary_only: bool
    address_table_sql: str
    geo_precision_clause: str
    geo_type_clause: str
    search_table_sql: str | None = None
    # The all-address projection bakes NPI existence, primary taxonomy and shared identities into each row.
    search_provider_facts: bool = False
    search_has_entity_type_code: bool = False
    search_has_address_score: bool = False
    search_has_network_scores: bool = False
    search_network_ids: tuple[int, ...] = ()
    search_has_npi_index: bool = False
    search_has_zip5_valid: bool = False
    search_has_primary_taxonomy_array: bool = False
    search_has_npi_exists: bool = False
    search_has_office_key: bool = False
    search_has_telehealth_only: bool = False
    use_office_identity: bool = False
    use_resolved_taxonomy_arrays: bool = False
    plan_member_sql: str | None = None
    claims_scope: Any | None = None
    name_has_trigram: bool = True
    include_total: bool = True
    address_has_entity_type: bool = False
    address_has_inferred_npi: bool = False
    address_has_confidence_score: bool = True
    combined_po_branch: NearbySqlQuery | None = None
    po_spatial_scope: Any | None = None
    po_bbox_prefilter: PoBboxPrefilter | None = None
    po_evidence_prefilter: PoEvidencePrefilter | None = None
    count_distinct_npis: bool = False
    extra_geo_branches: tuple[NearbySqlQuery, ...] = ()
    skip_primary_branch: bool = False
    address_has_geog: bool = False

    @property
    def has_multi_branches(self) -> bool:
        """Return True when nearby execution unions extra PO/custom branches or skips the primary arm."""
        return self.combined_po_branch is not None or bool(self.extra_geo_branches) or self.skip_primary_branch

    @property
    def search_extra_clause(self) -> str:
        """Rewrite base-table predicates to baked projection columns without altering cursor filters."""
        clause = self.extra_clause
        if self.search_provider_facts and self.claims_scope is not None:
            clause = rewrite_projected_claims_clause(clause, self.claims_scope)
        if self.search_has_entity_type_code:
            clause = clause.replace(GEO_ENTITY_TYPE_PREDICATE, "a.entity_type_code = :entity_type_code")
        if self.search_has_telehealth_only and "is_telehealth_only" not in clause:
            clause = f"{clause}\n       AND NOT COALESCE(a.is_telehealth_only, false)"
        if self.search_has_address_score:
            clause = clause.replace("a.confidence_score >=", "a.address_score >=")
        return clause

    @property
    def search_geo_precision_clause(self) -> str:
        """Use precomputed ZCTA validity on projections that populate zip5_valid."""
        if self.search_has_zip5_valid and self.geo_precision_clause == EXACT_GEO_PRECISION_CLAUSE:
            return (
                "\n                          AND COALESCE(a.address_precision, '') <> 'city_zip'"
                "\n                          AND a.zip5_valid"
            )
        return self.geo_precision_clause

    @property
    def has_inline_provider_facts(self) -> bool:
        """True when the projection proves NPI existence and no live provider column is needed."""
        return (
            bool(self.search_table_sql)
            and (self.search_provider_facts or self.search_has_npi_exists)
            and not _PROVIDER_COLUMN.search(self.search_extra_clause + self.ilike_clause)
        )

    @property
    def search_npi_exists_clause(self) -> str:
        """Require baked NPI existence on network projections that also keep inferred-NPI offices."""
        if self.search_has_npi_exists and not self.search_provider_facts:
            return "\n       AND a.npi_exists"
        return ""

    def with_legacy_plan_membership(self, page_clauses: tuple[str, str] | None) -> NearbySqlQuery:
        """Keep plan membership as a boolean filter during native address deduplication."""
        if self.search_table_sql or page_clauses is None:
            return self
        _, membership_filter = page_clauses
        return replace(self, extra_clause=membership_filter)


@dataclass(frozen=True, slots=True)
class ImportedGeoQuery:
    """The normalized native query and page state for an imported geo read."""

    nearby: NearbySqlQuery
    native_parameters: Mapping[str, object]
    limit: int
    cursor_anchor: tuple[str, str] | None


async def _fetch_imported_geo_page(database, import_context, request_session, imported_statements):
    """Check a signed cursor anchor and fetch one exact imported geo page."""

    async with _provider_list_connection(database, import_context, request_session) as connection:
        rows = await connection.all(imported_statements.page, **imported_statements.parameters)
        if imported_statements.anchor is not None:
            anchor_count_mapping = getattr(rows[0], "_mapping", {}) if rows else {}
            anchor_count = anchor_count_mapping.get("_geo_anchor_count")
            if int(anchor_count or 0) != 1:
                raise InvalidUsage("custom-import geo cursor anchor is unavailable")
        return rows


def build_imported_geo_statements(
    import_context: ProviderImportQuery,
    imported_query: ImportedGeoQuery,
    *,
    plan_member_sql: str | None = None,
    extra_filters: Sequence[str] = (),
    legacy_page_clauses: tuple[str, str] | None = None,
    include_total: bool = True,
) -> ImportedGeoStatements:
    """Build one unbounded eligible relation before imported sorting and paging."""

    if type(import_context) is not ProviderImportQuery:
        raise ValueError("custom-import geo context is invalid")
    if type(imported_query) is not ImportedGeoQuery:
        raise ValueError("custom-import geo query is invalid")
    if type(imported_query.limit) is not int or not 1 <= imported_query.limit <= 50:
        raise ValueError("custom-import geo page limit is invalid")
    if (
        not import_context.require_match
        and not getattr(import_context, "exclude_match", False)
        and not import_context.effective_order_terms
    ):
        raise ValueError("custom-import geo ordering is required")

    effective_nearby, is_spatial_first, scoped_nearby, deferred_provider_sql = _prepare_imported_geo_nearby(
        import_context=import_context,
        nearby=imported_query.nearby,
        plan_member_sql=plan_member_sql,
        extra_filters=extra_filters,
        legacy_page_clauses=legacy_page_clauses,
    )
    prefilter_plan = _resolve_geo_prefilter_plan(
        import_context=import_context,
        nearby=effective_nearby,
        native_parameters=imported_query.native_parameters,
        plan_member_sql=plan_member_sql,
        deferred_provider_sql=deferred_provider_sql,
        spatial_first=is_spatial_first,
    )
    parameters_by_name, normalized_anchor = _imported_geo_page_parameters(
        import_context, imported_query, prefilter_plan=prefilter_plan
    )
    common_ctes = _common_ctes(
        import_context=import_context,
        nearby=effective_nearby,
        scoped_nearby=scoped_nearby,
        deferred_provider_sql=deferred_provider_sql,
        is_spatial_first=is_spatial_first,
        prefilter_plan=prefilter_plan,
    )
    return _assemble_imported_geo_statements(
        common_ctes,
        import_context,
        imported_query.nearby,
        parameters_by_name=parameters_by_name,
        normalized_anchor=normalized_anchor,
        include_total=include_total,
        prefilter_plan=prefilter_plan,
    )


def _assemble_imported_geo_statements(
    common_ctes: str,
    import_context: ProviderImportQuery,
    nearby: NearbySqlQuery,
    *,
    parameters_by_name: Mapping[str, object],
    normalized_anchor: tuple[str, str] | None,
    include_total: bool,
    prefilter_plan: ImportPrefilterPlan | None,
) -> ImportedGeoStatements:
    """Assemble exact count, optional anchor verification, and page statements."""
    count = _statement(
        f"WITH {common_ctes}\nSELECT COUNT(*) AS total_count\n  FROM selected_geo",
        import_context,
        prefilter_plan=prefilter_plan,
    )
    if normalized_anchor is None:
        page = _page_statement(
            common_ctes,
            import_context,
            nearby,
            has_anchor=False,
            include_total=include_total,
            prefilter_plan=prefilter_plan,
        )
        return ImportedGeoStatements(count=count, page=page, anchor=None, parameters=parameters_by_name)
    anchor_ctes = _anchor_ctes(nearby)
    anchor = _statement(
        f"WITH {common_ctes},\n{anchor_ctes}\nSELECT COUNT(*) AS anchor_count\n  FROM cursor_anchor_rows",
        import_context,
        prefilter_plan=prefilter_plan,
    )
    anchored_ctes = (
        f"{common_ctes},\n{anchor_ctes},\ncursor_anchor AS MATERIALIZED (\n    SELECT * FROM cursor_anchor_rows\n)"
    )
    page = _page_statement(
        anchored_ctes,
        import_context,
        nearby,
        has_anchor=True,
        include_total=include_total,
        prefilter_plan=prefilter_plan,
    )
    return ImportedGeoStatements(count=count, page=page, anchor=anchor, parameters=parameters_by_name)


def _prepare_imported_geo_nearby(
    *,
    import_context: ProviderImportQuery,
    nearby: NearbySqlQuery,
    plan_member_sql: str | None,
    extra_filters: Sequence[str],
    legacy_page_clauses: tuple[str, str] | None,
) -> tuple[NearbySqlQuery, bool, NearbySqlQuery | None, str]:
    """Resolve effective nearby query, spatial-first flag, and optional deferred provider check."""
    nearby = nearby.with_legacy_plan_membership(legacy_page_clauses)
    if nearby.search_provider_facts and plan_member_sql is not None:
        scoped_clause, _ = nearby_extra_clauses(extra_filters, plan_member_sql, 0)
        nearby = replace(nearby, extra_clause=scoped_clause, plan_member_sql=plan_member_sql)
    is_spatial_first = (
        plan_member_sql is None and import_context.require_match and not import_context.prepared.normalized_order_terms
    )
    if nearby.has_multi_branches or _has_po_retained_prefilter(nearby):
        return nearby, is_spatial_first, None, ""
    deferred_split = (
        _deferred_import_provider_filter(nearby)
        if import_context.require_match and not import_context.has_native_scope and plan_member_sql is None
        else None
    )
    if deferred_split is None:
        return nearby, is_spatial_first, None, ""
    scoped_nearby, deferred_provider_sql = deferred_split
    return nearby, is_spatial_first, scoped_nearby, deferred_provider_sql


def _resolve_geo_prefilter_plan(
    *,
    import_context: ProviderImportQuery,
    nearby: NearbySqlQuery,
    native_parameters: Mapping[str, object],
    plan_member_sql: str | None,
    deferred_provider_sql: str,
    spatial_first: bool,
) -> ImportPrefilterPlan | None:
    """Resolve the optional bounded import-first prefilter plan for eligible projected geo scans."""
    if not should_defer_geo_collapse(import_context, nearby):
        return None
    npi_column, geo_source, filters = _native_geo_source(nearby, spatial_first=spatial_first)
    raw_projection = raw_geo_projection_sql(
        nearby,
        npi_column=npi_column,
        geography=_nearby_geography(nearby),
        row_keys=_address_row_key_columns(nearby.address_table_sql),
        score_expr=nearby_effective_score_expr_sql(nearby, alias="a"),
        calibrated_score_expr=nearby_calibrated_score_expr_sql(nearby, alias="a"),
    )
    return resolve_import_prefilter_plan(
        import_context,
        nearby,
        native_parameters,
        PrefilterSourceSpec(
            plan_member_sql=plan_member_sql,
            deferred_provider_sql=deferred_provider_sql,
            npi_column=npi_column,
            geo_source=geo_source,
            filters=filters,
            raw_projection=raw_projection,
        ),
    )


def _imported_geo_page_parameters(
    import_context: ProviderImportQuery,
    imported_query: ImportedGeoQuery,
    *,
    prefilter_plan: ImportPrefilterPlan | None = None,
) -> tuple[Mapping[str, object], tuple[str, str] | None]:
    """Bind the lookahead and any cursor anchor without mutating request parameters."""
    from api.network_provider_only_npi import apply_po_bbox_parameters

    parameters_by_name = dict(imported_query.native_parameters)
    apply_po_bbox_parameters(
        parameters_by_name,
        imported_query.nearby,
        parameters_by_name.get("in_lat"),
        parameters_by_name.get("in_long"),
        parameters_by_name.get("radius"),
    )
    if prefilter_plan is not None:
        for param_name, param_value in prefilter_plan.bbox_parameters.items():
            _add_parameter(parameters_by_name, param_name, param_value)
    _add_parameter(parameters_by_name, _PAGE_LIMIT_PARAMETER, imported_query.limit + 1)
    normalized_anchor = _normalized_cursor_anchor(imported_query.cursor_anchor)
    if normalized_anchor is not None:
        _add_parameter(parameters_by_name, _CURSOR_NPI_PARAMETER, normalized_anchor[0])
        _add_parameter(parameters_by_name, _CURSOR_ADDRESS_KEY_PARAMETER, normalized_anchor[1])
    parameters_by_name = _provider_list_parameters(parameters_by_name, import_context)
    if import_context.secondary_compiled is not None:
        parameters_by_name = merge_native_params(parameters_by_name, import_context.secondary_compiled)
    if prefilter_plan is not None:
        parameters_by_name = merge_native_params(parameters_by_name, prefilter_plan.prefilter.binding_rows)
        parameters_by_name = merge_native_params(parameters_by_name, prefilter_plan.prefilter.entity_lookup)
    return MappingProxyType(parameters_by_name), normalized_anchor


def _deferred_import_provider_filter(nearby: NearbySqlQuery) -> tuple[NearbySqlQuery, str] | None:
    """Split provider-only checks out of projected eligible-geo scans for required-match imports."""
    if not nearby.search_table_sql or nearby.has_inline_provider_facts:
        return None
    extra_src = nearby.search_extra_clause
    has_provider_pred = bool(_PROVIDER_COLUMN.search(extra_src + nearby.ilike_clause))
    if nearby.search_provider_facts and not has_provider_pred:
        return None
    split = _split_provider_filters(extra_src, nearby.ilike_clause)
    if split is None:
        return None
    a_extra, provider_predicates = split
    can_defer_primary = (
        nearby.use_taxonomy_filter
        and nearby.primary_only
        and not nearby.search_provider_facts
        and not nearby.search_has_primary_taxonomy_array
    )
    primary_sql = _primary_taxonomy_exists_sql(nearby, npi_expr="{alias}.npi_code") if can_defer_primary else ""
    provider_sql = f"\n       AND {_provider_exists_sql('{alias}.npi_code', provider_predicates)}{primary_sql}"
    return replace(nearby, extra_clause=a_extra, ilike_clause=""), provider_sql


def _deferred_collapse_primary_ctes(
    import_context: ProviderImportQuery,
    nearby: NearbySqlQuery,
    *,
    materialize_relation: bool,
    deferred_provider_sql: str,
    primary_target: str,
    sort_alias_prefix: str,
) -> str:
    """Filter raw projected geo rows by required imported NPIs before deduplicating offices."""
    from api.provider_list_sql import _is_unified_address_table

    row_keys = _address_row_key_columns(nearby.address_table_sql)
    tiebreaker_col = "location_key" if _is_unified_address_table(nearby.address_table_sql) else "type"
    has_primary_order = bool(import_context.prepared.normalized_order_terms)
    collapse_target = COLLAPSED_GEO_RELATION if has_primary_order else primary_target
    collapsed_cte = render_filtered_collapse_cte_sql(
        FilteredCollapseSpec(
            nearby=nearby,
            source_relation=_NATIVE_GEO_RELATION,
            import_relation=_IMPORT_RELATION,
            target_relation=collapse_target,
            row_keys=row_keys,
            score_expr=nearby_effective_score_expr_sql(nearby, alias="a"),
            calibrated_score_expr=nearby_calibrated_score_expr_sql(nearby, alias="a"),
            deferred_provider_sql=deferred_provider_sql,
            tiebreaker_column=tiebreaker_col,
        )
    )
    if not has_primary_order:
        return collapsed_cte
    ordered_cte = _selected_geo_cte(
        import_context,
        materialize_relation=materialize_relation,
        deferred_provider_sql="",
        cte_name=primary_target,
        sort_alias_prefix=sort_alias_prefix,
        native_relation=COLLAPSED_GEO_RELATION,
    )
    return f"{collapsed_cte},\n{ordered_cte}"


def _import_and_selected_geo_ctes(
    import_context: ProviderImportQuery,
    nearby: NearbySqlQuery,
    *,
    materialize_relation: bool,
    deferred_provider_sql: str,
    defer_collapse: bool,
) -> str:
    """Build custom-import relation CTE(s) and the final selected_geo CTE."""
    materialization = " MATERIALIZED" if materialize_relation else ""
    relation_cte = f"{_IMPORT_RELATION} AS{materialization} ({import_context.compiled.sql})"
    primary_target = _PRIMARY_SELECTED_GEO if import_context.has_secondary_order else "selected_geo"
    sort_alias_prefix = "_primary_sort_" if import_context.has_secondary_order else "sort_"
    if defer_collapse:
        primary_ctes = _deferred_collapse_primary_ctes(
            import_context,
            nearby,
            materialize_relation=materialize_relation,
            deferred_provider_sql=deferred_provider_sql,
            primary_target=primary_target,
            sort_alias_prefix=sort_alias_prefix,
        )
    else:
        primary_ctes = _selected_geo_cte(
            import_context,
            materialize_relation=materialize_relation,
            deferred_provider_sql=deferred_provider_sql,
            cte_name=primary_target,
            sort_alias_prefix=sort_alias_prefix,
        )
    if not import_context.has_secondary_order:
        return f"{relation_cte},\n{primary_ctes}"
    order_materialization = " MATERIALIZED" if import_context.has_native_scope else ""
    order_relation_cte = f"{_ORDER_IMPORT_RELATION} AS{order_materialization} ({import_context.secondary_compiled.sql})"
    selected_cte = _composed_order_selected_geo_cte(
        import_context,
        materialize_order=import_context.has_native_scope,
    )
    return f"{relation_cte},\n{primary_ctes},\n{order_relation_cte},\n{selected_cte}"


def _build_native_geo_cte(
    *,
    nearby: NearbySqlQuery,
    scoped_nearby: NearbySqlQuery | None,
    is_spatial_first: bool,
    is_deferred_collapse: bool,
    prefilter_plan: ImportPrefilterPlan | None,
) -> str:
    """Build the native_eligible_geo CTE using prefilter, combined PO, or standard spatial scan."""
    if nearby.has_multi_branches:
        return _combined_eligible_geo_cte(nearby, spatial_first=is_spatial_first)
    if _has_po_retained_prefilter(nearby) and prefilter_plan is None and not is_deferred_collapse:
        return _po_branch_eligible_geo_cte(nearby, spatial_first=is_spatial_first)
    if prefilter_plan is not None:
        npi_column, _geo_source, filters = _native_geo_source(nearby, spatial_first=is_spatial_first)
        raw_projection = raw_geo_projection_sql(
            nearby,
            npi_column=npi_column,
            geography=_nearby_geography(nearby),
            row_keys=_address_row_key_columns(nearby.address_table_sql),
            score_expr=nearby_effective_score_expr_sql(nearby, alias="a"),
            calibrated_score_expr=nearby_calibrated_score_expr_sql(nearby, alias="a"),
        )
        return render_prefiltered_raw_geo_cte_sql(
            prefilter_plan,
            relation_name=_NATIVE_GEO_RELATION,
            search_table_sql=nearby.search_table_sql,
            raw_projection=raw_projection,
            filters=filters,
            radius=_GEO_RADIUS,
        )
    if scoped_nearby is not None:
        return _native_eligible_geo_cte(
            scoped_nearby,
            projected_plan_membership=None,
            spatial_first=is_spatial_first,
            defer_provider_checks=True,
            raw_only=is_deferred_collapse,
        )
    return _native_eligible_geo_cte(
        nearby, projected_plan_membership=None, spatial_first=is_spatial_first, raw_only=is_deferred_collapse
    )


def _common_ctes(
    *,
    import_context: ProviderImportQuery,
    nearby: NearbySqlQuery,
    scoped_nearby: NearbySqlQuery | None,
    deferred_provider_sql: str,
    is_spatial_first: bool,
    prefilter_plan: ImportPrefilterPlan | None = None,
) -> str:
    """Build native eligible geo, imported relation(s), and selected_geo CTEs."""
    is_deferred_collapse = should_defer_geo_collapse(import_context, nearby)
    native_cte = _build_native_geo_cte(
        nearby=nearby,
        scoped_nearby=scoped_nearby,
        is_spatial_first=is_spatial_first,
        is_deferred_collapse=is_deferred_collapse,
        prefilter_plan=prefilter_plan,
    )
    materialize_relation = (
        import_context.require_match
        or getattr(import_context, "exclude_match", False)
        or import_context.has_native_scope
    )
    import_ctes = _import_and_selected_geo_ctes(
        import_context,
        nearby,
        materialize_relation=materialize_relation,
        deferred_provider_sql=deferred_provider_sql,
        defer_collapse=is_deferred_collapse,
    )
    return f"{native_cte},\n{import_ctes}"


def native_geo_entity_scope():
    """Use every native eligible address before imported filtering and paging."""

    native_geo = table(_NATIVE_GEO_RELATION, column("npi_code", BigInteger))
    return select(native_geo.c.npi_code).distinct()


def primary_selected_geo_entity_scope():
    """Scope secondary order-only geo reads to NPIs surviving native and primary filters."""

    primary_geo = table(_PRIMARY_SELECTED_GEO, column("npi_code", BigInteger))
    return select(primary_geo.c.npi_code).distinct()


BOUNDED_CONTINUATION_RADIUS_SHARE = 0.2
_BOUNDED_CONTINUATION_ATTEMPTS = 4
_PAST_EVERY_IDENTITY = MappingProxyType(
    {"cursor_npi": 9999999999, "cursor_address_key": "ffffffff-ffff-ffff-ffff-ffffffffffff"}
)
_GEO_CENTER = "Geography(ST_MakePoint(CAST(:in_long AS double precision), CAST(:in_lat AS double precision)))"
_GEO_RADIUS = ":radius * 1609.34"
_PAGE_EDGE = "CAST(:page_edge_meters AS double precision)"


def _native_geo_source(
    nearby: NearbySqlQuery,
    *,
    spatial_first: bool = False,
    defer_provider_checks: bool = False,
) -> tuple[str, str, str]:
    """Return the NPI column, row source and row filters shared by eligible-row reads."""
    on_search = bool(nearby.search_table_sql)
    can_defer_primary = defer_provider_checks and nearby.use_taxonomy_filter and nearby.primary_only
    taxonomy_where = _taxonomy_filter_where(
        nearby,
        on_search=on_search,
        spatial_first=spatial_first,
        defer_primary_exists=can_defer_primary,
    )
    if defer_provider_checks:
        npi_column, npi_join, npi_not_null = "a.npi", "", "\n       AND a.npi IS NOT NULL"
        npi_exists_clause = ""
    else:
        npi_column, npi_join = _search_npi_source(nearby) if on_search else _LIVE_NPI_SOURCE
        npi_not_null = ""
        npi_exists_clause = nearby.search_npi_exists_clause if on_search else ""
    geo_source = f"{nearby.search_table_sql or nearby.address_table_sql} AS a{npi_join}"
    extra_clause = nearby.search_extra_clause if on_search else nearby.extra_clause
    precision_clause = nearby.search_geo_precision_clause if on_search else nearby.geo_precision_clause
    filters = f"""
       AND a.lat IS NOT NULL
       AND a.long IS NOT NULL
       AND a.address_key IS NOT NULL{npi_not_null}{npi_exists_clause}{taxonomy_where}
       {precision_clause}
       {nearby.geo_type_clause}
       {extra_clause}{nearby.ilike_clause}"""
    return npi_column, geo_source, filters


_PTG2_PLAN_MEMBER_BRANCH_RE = re.compile(
    r"^\s*SELECT\s+npi\s+FROM\s+[\w.\"]*\bptg2_v[34]_npi_scope\b\"?\s+"
    r"WHERE\s+snapshot_key\s*=\s*(?:ANY\s*\((?:[^()]|\([^()]*\))+\)|:[\w]+)\s*$",
    re.IGNORECASE,
)


def _direct_ptg2_plan_exists_sql(nearby: NearbySqlQuery) -> str | None:
    """Probe indexed ptg2 NPI scope tables per row instead of materializing huge plans."""
    plan_sql = (nearby.plan_member_sql or "").strip()
    if not plan_sql or not nearby.search_table_sql or nearby.ilike_clause:
        return None
    branches = re.split(r"\bUNION\s+ALL\b|\bUNION\b", plan_sql, flags=re.IGNORECASE)
    if not all(_PTG2_PLAN_MEMBER_BRANCH_RE.match(branch) for branch in branches):
        return None
    exists_arms = [f"EXISTS ({branch.strip()} AND npi = a.npi)" for branch in branches]
    return exists_arms[0] if len(exists_arms) == 1 else f"({' OR '.join(exists_arms)})"


def _plan_member_predicate_sql(nearby: NearbySqlQuery, scope_cte: str, scope_name: str) -> tuple[str, str]:
    """Return (cte_prefix, npi_predicate), bypassing plan_members CTE for ptg2 scope lookups."""
    direct_exists = _direct_ptg2_plan_exists_sql(nearby) if scope_name == "plan_members" else None
    if direct_exists is not None:
        return "", direct_exists
    return f"{scope_cte},\n", f"(a.npi IN (SELECT npi FROM {scope_name})) IS TRUE"


def _page_edge_scope_source(nearby: NearbySqlQuery) -> tuple[str, str, str, str]:
    """Resolve the FROM source, filters, and optional scope CTE for bounded page-edge probes."""
    scope_cte, scope_name, local_extra, deferred_exists, clears_ilike = (
        search_scope_cte(nearby)
        if nearby.search_table_sql and nearby.search_provider_facts
        else ("", "", "", "", False)
    )
    if not scope_cte:
        npi_column, geo_source, filters = _native_geo_source(nearby)
        return "", npi_column, geo_source, filters
    scoped_nearby = replace(
        nearby,
        extra_clause=local_extra,
        ilike_clause="" if clears_ilike else nearby.ilike_clause,
        plan_member_sql=None,
        claims_scope=None,
    )
    npi_column, geo_source, filters = _native_geo_source(scoped_nearby)
    if scope_name == "claims_members":
        geo_source += f"\n      JOIN {scope_name} AS _claims_scope ON _claims_scope.npi = a.npi"
        filters += deferred_exists.replace("a._claims_in_filter_year", "_claims_scope._claims_in_filter_year")
        return f"WITH {scope_cte}\n", npi_column, geo_source, filters
    cte_prefix, membership_sql = _plan_member_predicate_sql(nearby, scope_cte, scope_name)
    filters += f"\n       AND {membership_sql}{deferred_exists}"
    return (f"WITH {cte_prefix[:-2]}\n" if cte_prefix else ""), npi_column, geo_source, filters


def build_nearby_page_edge_sql(
    nearby: NearbySqlQuery,
    *,
    legacy_page_clauses: tuple[str, str] | None = None,
    include_cursor: bool = True,
) -> str:
    """Find how far the next ``:limit`` raw rows after the cursor reach inside the central share of the radius.

    Later identities cannot precede those rows, so a continuation only has to dedupe the disc that holds them.
    NULL means the rows run past ``:page_edge_share`` of the radius, where one read of the whole radius is cheaper.
    """
    nearby = nearby.with_legacy_plan_membership(legacy_page_clauses)
    on_search = bool(nearby.search_table_sql)
    split = None
    if not nearby.has_inline_provider_facts and (
        not (on_search and nearby.search_provider_facts)
        or (_PROVIDER_COLUMN.search(nearby.search_extra_clause) and not search_scope_cte(nearby)[0])
    ):
        extra_src = nearby.search_extra_clause if on_search else nearby.extra_clause
        split = _split_provider_filters(extra_src, nearby.ilike_clause)
    if split is not None:
        a_extra, provider_predicates = split
        a_nearby = replace(nearby, extra_clause=a_extra, ilike_clause="")
        npi_column, geo_source, filters = _native_geo_source(a_nearby, defer_provider_checks=False)
        npi_column = "a.npi"
        geo_source = f"{nearby.search_table_sql or nearby.address_table_sql} AS a"
        filters += f"\n   AND {_provider_exists_sql('a.npi', provider_predicates)}"
        scope_prefix = ""
    else:
        scope_prefix, npi_column, geo_source, filters = _page_edge_scope_source(nearby)
    distance = f"{_nearby_geography(nearby)} <-> {_GEO_CENTER}"
    id_col = nearby_identity_column(nearby)
    cursor_filter = (
        f"\n   AND ({distance}, {npi_column}, a.{id_col}) > (\n"
        "       CAST(:cursor_distance_meters AS double precision),\n"
        "       CAST(:cursor_npi AS bigint),\n"
        "       CAST(:cursor_address_key AS uuid))"
        if include_cursor
        else ""
    )
    edge_where = f"ST_DWithin({_nearby_geography(nearby)}, {_GEO_CENTER}, {_GEO_RADIUS} * :page_edge_share){filters}{cursor_filter}"
    edge_plan = optimize_network_geo_scan(
        nearby,
        from_sql=geo_source,
        where_sql=edge_where,
        default_score_expr=None,
        need_order_score=False,
        isolate_ownership=False,
    )
    return f"""{scope_prefix}SELECT {distance} AS page_edge_meters
  FROM {edge_plan.from_sql}
 WHERE {edge_plan.where_sql}
 ORDER BY {distance}
OFFSET :limit - 1 LIMIT 1"""


def _unscoped_name_geo_cte(
    nearby: NearbySqlQuery,
    unscoped: tuple[str, str, bool],
    *,
    spatial_first: bool,
    radius: str,
    raw_only: bool,
) -> str:
    local_extra, _deferred_exists, _use_capped_probe = unscoped
    scoped_nearby = replace(nearby, extra_clause=local_extra, ilike_clause="", plan_member_sql=None)
    _npi_column, _geo_source, filters = _native_geo_source(scoped_nearby, spatial_first=spatial_first)
    row_keys = _address_row_key_columns(nearby.address_table_sql)
    if raw_only:
        return projected_unscoped_name_raw_geo_cte(
            nearby,
            unscoped,
            relation_name=_NATIVE_GEO_RELATION,
            filters=filters,
            lookup_filters=filters,
            radius=radius,
            row_keys=row_keys,
        )
    return projected_unscoped_name_eligible_cte(
        nearby,
        unscoped,
        relation_name=_NATIVE_GEO_RELATION,
        filters=filters,
        lookup_filters=filters,
        radius=radius,
        row_keys=row_keys,
        tiebreaker=nearby_row_tiebreaker(nearby.address_table_sql),
    )


def _projected_eligible_geo_cte(
    nearby: NearbySqlQuery, *, spatial_first: bool, cursor_bounded: bool, radius: str, raw_only: bool = False
) -> str | None:
    """Return a materialized-scope eligible-geo CTE when provider_geo_search carries plan/name filters."""
    unscoped = unscoped_name_scope(nearby)
    if unscoped is not None:
        return _unscoped_name_geo_cte(nearby, unscoped, spatial_first=spatial_first, radius=radius, raw_only=raw_only)
    scope_cte, scope_name, local_extra, deferred_exists, clears_ilike = search_scope_cte(nearby)
    if not scope_cte:
        return None
    scoped_nearby = replace(
        nearby,
        extra_clause=local_extra,
        ilike_clause="" if clears_ilike else nearby.ilike_clause,
        plan_member_sql=None,
        claims_scope=None,
    )
    npi_column, geo_source, filters = _native_geo_source(scoped_nearby, spatial_first=spatial_first)
    if not (cursor_bounded and not clears_ilike and scope_name != "claims_members"):
        row_keys = _address_row_key_columns(nearby.address_table_sql)
        scope_args = (scope_cte, scope_name, deferred_exists)
        if raw_only:
            return projected_full_join_raw_geo_cte(
                nearby,
                scope_args,
                relation_name=_NATIVE_GEO_RELATION,
                geo_source=geo_source,
                filters=filters,
                radius=radius,
                row_keys=row_keys,
            )
        return projected_full_join_eligible_cte(
            nearby,
            scope_args,
            relation_name=_NATIVE_GEO_RELATION,
            geo_source=geo_source,
            filters=filters,
            radius=radius,
            row_keys=row_keys,
            tiebreaker=nearby_row_tiebreaker(nearby.address_table_sql),
        )
    cte_prefix, membership_sql = _plan_member_predicate_sql(nearby, scope_cte, scope_name)
    filters += f"\n       AND {membership_sql}{deferred_exists}"
    return _eligible_geo_cte_sql(
        nearby,
        npi_column=npi_column,
        geo_source=geo_source,
        filters=filters,
        radius=radius,
        preceding_ctes=cte_prefix,
        raw_only=raw_only,
    )


def _full_join_verified_geo_sql(
    row_projection: str, right_relation_sql: str, right_alias: str, right_column: str, trailing_predicate: str = ""
) -> str:
    return f"""{_NATIVE_GEO_RELATION} AS MATERIALIZED (
    SELECT {row_projection}
      FROM (
          SELECT s.*, {right_alias}.{right_column} AS _verified_npi
            FROM spatial_eligible_geo AS s
       FULL JOIN {right_relation_sql} AS {right_alias} ON {right_alias}.{right_column} = s.npi_code
          OFFSET 0
      ) AS joined
     WHERE joined.npi_code IS NOT NULL AND joined._verified_npi IS NOT NULL{trailing_predicate}
)"""


def _verified_geo_row_projection(nearby: NearbySqlQuery, scoped_nearby: NearbySqlQuery, *, raw_only: bool) -> str:
    row_keys = _address_row_key_columns(nearby.address_table_sql)
    if raw_only:
        cols = raw_geo_output_columns(
            scoped_nearby,
            row_keys=row_keys,
            score_expr=nearby_effective_score_expr_sql(scoped_nearby, alias="a"),
            calibrated_score_expr=nearby_calibrated_score_expr_sql(scoped_nearby, alias="a"),
        )
        return ", ".join(f"joined.{col}" for col in cols)
    office_joined = (
        ("joined._geo_office_key", "joined._geo_shares_office", "joined._geo_public_distance_meters")
        if nearby.use_office_identity
        else ()
    )
    return ", ".join(
        ("joined.npi_code", "joined.address_key", "joined.cursor_distance_meters")
        + tuple(f"joined._geo_address_{col}" for col in row_keys)
        + office_joined
    )


def _distinct_npi_verified_geo_cte(
    nearby: NearbySqlQuery,
    *,
    spatial_first: bool,
    radius: str,
    raw_only: bool = False,
    use_combined_name_probe: bool = False,
) -> str | None:
    """Deduplicate spatial offices first, then verify mrf.npi at most once per distinct NPI."""
    split = _split_provider_filters(nearby.search_extra_clause, nearby.ilike_clause)
    if split is None:
        return None
    a_extra, provider_predicates = split
    can_defer_primary = (
        nearby.use_taxonomy_filter
        and nearby.primary_only
        and not nearby.search_provider_facts
        and not nearby.search_has_primary_taxonomy_array
    )
    scoped_nearby = replace(nearby, extra_clause=a_extra, ilike_clause="")
    _npi_col, geo_source, filters = _native_geo_source(
        scoped_nearby, spatial_first=spatial_first, defer_provider_checks=True
    )
    spatial_gate = ""
    if nearby.ilike_clause:
        spatial_gate = (
            combined_name_probe_spatial_gate_sql(_MAX_NETWORK_NAME_PROBE_NPIS)
            if use_combined_name_probe
            else "\n       AND EXISTS (SELECT 1 FROM matched_provider_npis)"
        )
    spatial_cte = _eligible_geo_cte_sql(
        scoped_nearby,
        npi_column="a.npi",
        geo_source=geo_source,
        filters=f"{filters}\n       AND a.npi IS NOT NULL{spatial_gate}",
        radius=radius,
        preceding_ctes="",
        relation_name="spatial_eligible_geo",
        raw_only=raw_only,
    )
    primary_check = _primary_taxonomy_exists_sql(nearby, npi_expr="u.npi_code") if can_defer_primary else ""
    row_projection = _verified_geo_row_projection(nearby, scoped_nearby, raw_only=raw_only)
    if nearby.ilike_clause:
        verified_cte = _full_join_verified_geo_sql(
            row_projection, "matched_provider_npis", "m", "npi", primary_check.replace("u.npi_code", "joined.npi_code")
        )
        matched_body = (
            combined_name_probe_matched_npis_sql(provider_predicates, _MAX_NETWORK_NAME_PROBE_NPIS)
            if use_combined_name_probe
            else f"    SELECT d.npi FROM mrf.npi AS d WHERE TRUE{provider_predicates}"
        )
        return f"matched_provider_npis AS MATERIALIZED (\n{matched_body}\n),\n{spatial_cte},\n{verified_cte}"
    distinct_verified_sql = (
        "(SELECT u.npi_code FROM (SELECT DISTINCT npi_code FROM spatial_eligible_geo) AS u "
        f"WHERE {_provider_exists_sql('u.npi_code', provider_predicates)}{primary_check})"
    )
    verified_cte = _full_join_verified_geo_sql(row_projection, distinct_verified_sql, "_verified_npis", "npi_code")
    return f"{spatial_cte},\n{verified_cte}"


def _native_eligible_geo_cte(
    nearby: NearbySqlQuery,
    *,
    projected_plan_membership: str | None = None,
    spatial_first: bool = False,
    cursor_bounded: bool = False,
    defer_provider_checks: bool = False,
    raw_only: bool = False,
    use_combined_name_probe: bool = False,
    relation_name: str = _NATIVE_GEO_RELATION,
) -> str:
    """Build the deduplicated eligible-address CTE for cursor and custom-import geo queries."""
    on_search = bool(nearby.search_table_sql)
    # <-> is spherical while ST_DWithin is spheroidal: widen a bounded disc by more than their largest difference.
    radius = f"LEAST({_GEO_RADIUS}, {_PAGE_EDGE} * 1.01)" if cursor_bounded else _GEO_RADIUS
    if projected_plan_membership is None and on_search and nearby.search_provider_facts and not defer_provider_checks:
        projected_cte = _projected_eligible_geo_cte(
            nearby, spatial_first=spatial_first, cursor_bounded=cursor_bounded, radius=radius, raw_only=raw_only
        )
        if projected_cte is not None:
            return projected_cte
    if (
        projected_plan_membership is None
        and on_search
        and not defer_provider_checks
        and _search_npi_source(nearby) == _LIVE_NPI_SOURCE
    ):
        verified_cte = _distinct_npi_verified_geo_cte(
            nearby,
            spatial_first=spatial_first,
            radius=radius,
            raw_only=raw_only,
            use_combined_name_probe=use_combined_name_probe,
        )
        if verified_cte is not None:
            return verified_cte
    npi_column, geo_source, filters = _native_geo_source(
        nearby, spatial_first=spatial_first, defer_provider_checks=defer_provider_checks
    )
    if use_combined_name_probe:
        filters = (
            f"\n       AND {COMBINED_NAME_PROBE_GATE_SQL}"
            f"\n       AND ((SELECT n FROM _combined_name_probe_count) > {_MAX_NETWORK_NAME_PROBE_NPIS}"
            " OR a.npi = ANY(ARRAY(SELECT npi FROM _combined_name_probe)))" + filters
        )
    preceding_ctes = ""
    if projected_plan_membership is not None:
        preceding_ctes, npi_column, geo_source, filters = _plan_prefilter_source(
            nearby, projected_plan_membership, geo_source=geo_source, filters=filters, radius=radius
        )
    return _eligible_geo_cte_sql(
        nearby,
        npi_column=npi_column,
        geo_source=geo_source,
        filters=filters,
        radius=radius,
        preceding_ctes=preceding_ctes,
        raw_only=raw_only,
        relation_name=relation_name,
    )


def _plan_prefilter_source(
    nearby: NearbySqlQuery,
    projected_plan_membership: str,
    *,
    geo_source: str,
    filters: str,
    radius: str,
) -> tuple[str, str, str, str]:
    if not nearby.search_table_sql or not nearby.search_provider_facts:
        raise ValueError("plan membership prefilter requires a provider geo projection")
    row_keys = _address_row_key_columns(nearby.address_table_sql)
    score_cols = ("address_score",) if nearby.search_has_address_score else ()
    office_cols = ("office_key", "shares_office") if nearby.use_office_identity else ()
    columns = ", ".join(
        f"a.{column}"
        for column in dict.fromkeys(("npi", "address_key", "geo", "type", *score_cols, *office_cols, *row_keys))
    )
    preceding_ctes = f"""plan_member_npis AS MATERIALIZED ({projected_plan_membership}),
bounding_members AS MATERIALIZED (
    SELECT {columns}
      FROM {geo_source}
     WHERE {_nearby_geography(nearby)} && _ST_Expand({_GEO_CENTER}, {radius}){filters}
       AND a.npi IN (SELECT npi FROM plan_member_npis)
),
"""
    return preceding_ctes, "a.npi", "bounding_members AS a", ""


def nearby_calibrated_score_expr_sql(nearby: NearbySqlQuery, *, alias: str = "a") -> str | None:
    """Return the calibrated public address score SQL expression for projected geo-search rows."""
    if not nearby.search_table_sql:
        return None
    if nearby.search_has_address_score:
        return f"{alias}.address_score"
    if nearby.search_has_network_scores:
        return f"{alias}.confidence_score"
    return None


def nearby_effective_score_expr_sql(nearby: NearbySqlQuery, *, alias: str = "a") -> str | None:
    """Return the effective request-scoped score SQL expression for projected geo-search rows."""
    if not nearby.search_table_sql:
        return None
    if nearby.search_has_address_score:
        return f"{alias}.address_score"
    if nearby.search_has_network_scores:
        ids = [int(nid) for nid in nearby.search_network_ids if int(nid) > 0]
        if len(ids) == 1:
            nid = ids[0]
            return (
                f"COALESCE({alias}.network_scores[public.idx({alias}.canonical_network_ids, {nid})], "
                f"{alias}.confidence_score)"
            )
        if len(ids) > 1:
            terms = ", ".join(
                f"COALESCE({alias}.network_scores[public.idx({alias}.canonical_network_ids, {nid})], -1)" for nid in ids
            )
            return f"GREATEST({terms})"
        return f"{alias}.max_network_score"
    return None


def _nearby_effective_score_order_sql(nearby: NearbySqlQuery, *, alias: str = "a") -> str:
    """Break duplicate `(npi, address_key)` ties by effective score without altering outer keyset order."""
    from api.provider_list_sql import _is_unified_address_table

    if nearby.search_table_sql:
        score_expr = nearby_effective_score_expr_sql(nearby, alias=alias)
        return f"{score_expr} DESC NULLS LAST,\n              " if score_expr else ""
    if _is_unified_address_table(nearby.address_table_sql):
        parts: list[str] = []
        if nearby.address_has_entity_type:
            parts.append(f"(COALESCE({alias}.entity_type, 'npi') = 'facility_anchor') ASC,\n              ")
        if nearby.address_has_confidence_score:
            parts.append(f"{alias}.confidence_score DESC NULLS LAST,\n              ")
        return "".join(parts)
    return ""


def _render_distinct_eligible_geo_sql(spec: RawGeoCteSpec, office_page_cols: str) -> str:
    address_key_columns = ",\n           ".join(f"a.{col} AS _geo_address_{col}" for col in spec.row_keys)
    id_col = nearby_identity_column(spec.nearby)
    office_tie_order = nearby_office_member_tie_order(spec.nearby, alias="a")
    score_order = (
        f"{spec.score_expr} DESC NULLS LAST,\n              "
        if spec.nearby.search_table_sql and spec.score_expr
        else _nearby_effective_score_order_sql(spec.nearby)
    )
    return f"""{spec.preceding_ctes}{spec.relation_name} AS MATERIALIZED (
    SELECT DISTINCT ON ({spec.npi_column}, a.{id_col})
           {spec.npi_column} AS npi_code, a.address_key,
           {spec.geography} <-> {_GEO_CENTER} AS cursor_distance_meters,
           {address_key_columns}{office_page_cols}
      FROM {spec.from_sql}
     WHERE {spec.where_sql}
     ORDER BY {spec.npi_column} ASC, a.{id_col} ASC, {spec.geography} <-> {_GEO_CENTER} ASC,
              {office_tie_order}{score_order}CASE a.type
                  WHEN 'primary' THEN 0 WHEN 'practice' THEN 1 WHEN 'site' THEN 2 WHEN 'secondary' THEN 3 ELSE 9
              END ASC, {nearby_row_tiebreaker(spec.nearby.address_table_sql)}
)"""


def _eligible_geo_cte_sql(
    nearby: NearbySqlQuery,
    *,
    npi_column: str,
    geo_source: str,
    filters: str,
    radius: str,
    preceding_ctes: str,
    relation_name: str = _NATIVE_GEO_RELATION,
    raw_only: bool = False,
) -> str:
    """Render the standard DISTINCT ON eligible-address CTE."""
    row_keys = _address_row_key_columns(nearby.address_table_sql)
    geography = _nearby_geography(nearby)
    preceding_ctes, npi_column, geography, geo_source, where_sql, score_expr, cal_score = resolve_eligible_geo_scan(
        nearby,
        EligibleGeoScanRequest(
            preceding_ctes=preceding_ctes,
            relation_name=relation_name,
            npi_column=npi_column,
            geography=geography,
            geo_source=geo_source,
            where_sql=f"ST_DWithin({geography}, {_GEO_CENTER}, {radius}){filters}",
            row_keys=row_keys,
            default_score=nearby_effective_score_expr_sql(nearby, alias="a"),
            cal_score=nearby_calibrated_score_expr_sql(nearby, alias="a"),
        ),
    )
    spec = RawGeoCteSpec(
        nearby,
        preceding_ctes,
        relation_name,
        npi_column,
        geography,
        geo_source,
        where_sql,
        row_keys,
        score_expr,
        cal_score,
    )
    if raw_only:
        return render_raw_geo_cte_sql(spec)
    office_page_cols = nearby_office_page_columns(nearby, alias="a")
    if nearby.use_office_identity:
        return render_office_eligible_cte_sql(
            OfficeEligibleCteSpec(
                preceding_ctes,
                relation_name,
                npi_column,
                geography,
                _GEO_CENTER,
                geo_source,
                where_sql,
                row_keys,
                office_page_cols,
                spec.score_expr,
                spec.calibrated_score_expr,
            )
        )
    return _render_distinct_eligible_geo_sql(spec, office_page_cols)


def _nearby_geography(nearby: NearbySqlQuery) -> str:
    if nearby.search_table_sql:
        return "a.geo"
    if nearby.address_has_geog:
        return "a.geog"
    return "Geography(ST_MakePoint((a.long)::double precision, (a.lat)::double precision))"


def _address_row_key_columns(address_table_sql: str) -> tuple[str, ...]:
    from api.provider_list_sql import _is_unified_address_table

    if _is_unified_address_table(address_table_sql):
        return ("location_key",)
    return ("checksum", "type")


def _unranked_selected_geo_cte(
    import_context: ProviderImportQuery,
    deferred_provider_sql: str,
    *,
    cte_name: str = "selected_geo",
) -> str:
    """Build the selected_geo CTE when no primary imported order terms apply."""

    provider_guard = deferred_provider_sql.format(alias=_NATIVE_GEO_RELATION) if deferred_provider_sql else ""
    if getattr(import_context, "exclude_match", False):
        return (
            f"{cte_name} AS MATERIALIZED (\n"
            f"    SELECT * FROM {_NATIVE_GEO_RELATION}\n"
            "     WHERE NOT EXISTS (\n"
            f"         SELECT 1 FROM {_IMPORT_RELATION} AS imported\n"
            f"          WHERE imported.entity_value = {_NATIVE_GEO_RELATION}.npi_code::text\n"
            f"     ){provider_guard}\n"
            ")"
        )
    return (
        f"{cte_name} AS MATERIALIZED (\n"
        f"    SELECT * FROM {_NATIVE_GEO_RELATION}\n"
        f"     WHERE ({_NATIVE_GEO_RELATION}.npi_code::text IN ("
        f"SELECT entity_value FROM {_IMPORT_RELATION})) IS TRUE{provider_guard}\n"
        ")"
    )


def _primary_import_columns(import_context: ProviderImportQuery, sort_alias_prefix: str) -> tuple[str, ...]:
    """Return primary entity and sort column expressions for selected_geo projection."""
    sort_projections = tuple(
        f"imported.sort_{ordinal}"
        if sort_alias_prefix == "sort_"
        else f"imported.sort_{ordinal} AS {sort_alias_prefix}{ordinal}"
        for ordinal, _term in enumerate(import_context.prepared.normalized_order_terms)
    )
    return ("imported.entity_value AS _custom_import_entity_value", *sort_projections)


def _selected_geo_cte(
    import_context: ProviderImportQuery,
    *,
    materialize_relation: bool | None = None,
    deferred_provider_sql: str = "",
    cte_name: str = "selected_geo",
    sort_alias_prefix: str = "sort_",
    native_relation: str = _NATIVE_GEO_RELATION,
) -> str:
    """Build the selected_geo CTE combining native spatial rows with the primary imported relation."""

    if materialize_relation is None:
        materialize_relation = (
            import_context.require_match
            or getattr(import_context, "exclude_match", False)
            or import_context.has_native_scope
        )
    if not import_context.prepared.normalized_order_terms:
        # Keep membership as a hashable subplan when spatial cardinality is underestimated.
        return _unranked_selected_geo_cte(import_context, deferred_provider_sql, cte_name=cte_name)

    import_columns = _primary_import_columns(import_context, sort_alias_prefix)
    if materialize_relation:
        # Join the two materialized CTEs once via FULL JOIN + OFFSET 0 so PostgreSQL
        # cannot collapse it to an underestimated Nested Loop join.
        select_import_columns = ",\n                 ".join(import_columns)
        require_match_clause = (
            "\n       AND joined._custom_import_entity_value IS NOT NULL" if import_context.require_match else ""
        )
        provider_guard = deferred_provider_sql.format(alias="joined") if deferred_provider_sql else ""
        return (
            f"{cte_name} AS MATERIALIZED (\n"
            "    SELECT joined.*\n"
            "      FROM (\n"
            f"          SELECT {native_relation}.*,\n"
            f"                 {select_import_columns}\n"
            f"            FROM {native_relation}\n"
            f"       FULL JOIN {_IMPORT_RELATION} AS imported\n"
            f"              ON imported.entity_value = {native_relation}.npi_code::text\n"
            "          OFFSET 0\n"
            "      ) AS joined\n"
            f"     WHERE joined.npi_code IS NOT NULL{require_match_clause}{provider_guard}\n"
            ")"
        )
    select_import_columns = ",\n           ".join(import_columns)
    return (
        f"{cte_name} AS MATERIALIZED (\n"
        f"    SELECT {native_relation}.*,\n"
        f"           {select_import_columns}\n"
        f"      FROM {native_relation}\n"
        f" LEFT JOIN {_IMPORT_RELATION} AS imported\n"
        f"        ON imported.entity_value = {native_relation}.npi_code::text\n"
        ")"
    )


def _composed_order_selected_geo_cte(
    import_context: ProviderImportQuery,
    *,
    materialize_order: bool,
) -> str:
    """Attach optional secondary order-import sort columns onto primary_selected_geo."""

    composed_columns = [
        "order_imported.entity_value AS _custom_import_order_entity_value",
        *(
            f"{_PRIMARY_SELECTED_GEO}._primary_sort_{term.source_ordinal} AS sort_{ordinal}"
            if term.source == "primary"
            else f"order_imported.sort_{term.source_ordinal} AS sort_{ordinal}"
            for ordinal, term in enumerate(import_context.composed_order_terms)
        ),
    ]
    if materialize_order:
        select_columns = ",\n                 ".join(composed_columns)
        return (
            "selected_geo AS MATERIALIZED (\n"
            "    SELECT joined.*\n"
            "      FROM (\n"
            f"          SELECT {_PRIMARY_SELECTED_GEO}.*,\n"
            f"                 {select_columns}\n"
            f"            FROM {_PRIMARY_SELECTED_GEO}\n"
            f"       FULL JOIN {_ORDER_IMPORT_RELATION} AS order_imported\n"
            f"              ON order_imported.entity_value = {_PRIMARY_SELECTED_GEO}.npi_code::text\n"
            "          OFFSET 0\n"
            "      ) AS joined\n"
            "     WHERE joined.npi_code IS NOT NULL\n"
            ")"
        )
    select_columns = ",\n           ".join(composed_columns)
    return (
        "selected_geo AS MATERIALIZED (\n"
        f"    SELECT {_PRIMARY_SELECTED_GEO}.*,\n"
        f"           {select_columns}\n"
        f"      FROM {_PRIMARY_SELECTED_GEO}\n"
        f" LEFT JOIN {_ORDER_IMPORT_RELATION} AS order_imported\n"
        f"        ON order_imported.entity_value = {_PRIMARY_SELECTED_GEO}.npi_code::text\n"
        ")"
    )


def _primary_taxonomy_exists_sql(nearby: NearbySqlQuery, *, npi_expr: str = "a.npi") -> str:
    codes_expr = (
        "CAST(:_resolved_taxonomy_codes AS text[])"
        if nearby.use_resolved_taxonomy_arrays
        else f"ARRAY(SELECT code FROM mrf.nucc_taxonomy WHERE {nearby.taxonomy_conditions})"
    )
    return (
        "\n       AND EXISTS ("
        "SELECT 1 FROM mrf.npi_taxonomy AS provider_taxonomy "
        f"WHERE provider_taxonomy.npi = {npi_expr} "
        "AND provider_taxonomy.healthcare_provider_taxonomy_code "
        f"= ANY ({codes_expr}) "
        "AND UPPER(COALESCE("
        "provider_taxonomy.healthcare_provider_primary_taxonomy_switch, '')) = 'Y')"
    )


def _taxonomy_filter_where(
    nearby: NearbySqlQuery,
    *,
    on_search: bool = False,
    spatial_first: bool = False,
    defer_primary_exists: bool = False,
) -> str:
    if not nearby.use_taxonomy_filter:
        return ""
    if nearby.use_resolved_taxonomy_arrays:
        taxonomy_int_codes = "CAST(:_resolved_taxonomy_int_codes AS integer[])"
        taxonomy_text_codes = "CAST(:_resolved_taxonomy_codes AS text[])"
    else:
        # The uncorrelated taxonomy lookup runs once as an init plan.
        taxonomy_int_codes = f"(SELECT ARRAY_AGG(int_code) FROM mrf.nucc_taxonomy WHERE {nearby.taxonomy_conditions})"
        taxonomy_text_codes = (
            f"ARRAY(SELECT CAST(code AS text) FROM mrf.nucc_taxonomy WHERE {nearby.taxonomy_conditions})"
        )
    taxonomy_match = f"a.taxonomy_array && {taxonomy_int_codes}"
    typed_primary_codes = nearby.primary_only and on_search and nearby.search_provider_facts
    typed_primary_ints = nearby.primary_only and on_search and nearby.search_has_primary_taxonomy_array
    if spatial_first and typed_primary_codes:
        # Exact totals visit the whole radius. Keep overlap as a filter so the smaller spatial index can be used.
        taxonomy_match = f"COALESCE({taxonomy_match}, FALSE)"
    taxonomy_where = f"\n       AND {taxonomy_match}"
    if typed_primary_ints:
        taxonomy_where += f"\n       AND a.primary_taxonomy_array && {taxonomy_int_codes}"
    elif typed_primary_codes:
        taxonomy_where += f"\n       AND a.primary_taxonomy_codes && {taxonomy_text_codes}"
    elif nearby.primary_only and not defer_primary_exists:
        taxonomy_where += _primary_taxonomy_exists_sql(nearby, npi_expr="a.npi")
    return taxonomy_where


def nearby_row_tiebreaker(address_table_sql: str, *, alias: str = "a") -> str:
    """Return the deterministic address-column tie breaker for nearby SQL."""

    from api.provider_list_sql import _is_unified_address_table

    column_name = "location_key" if _is_unified_address_table(address_table_sql) else "type"
    return f"{alias}.{column_name} ASC"


def nearby_batch_identities(
    batch_rows: Sequence[Any],
    *,
    use_office_identity: bool = False,
) -> tuple[set[tuple[int, str]], tuple[float, int, str] | None]:
    """Return page identities and the final native KNN cursor from one batch."""

    batch_identities: set[tuple[int, str]] = set()
    last_cursor = None
    for batch_row in batch_rows:
        row_mapping = getattr(batch_row, "_mapping", None)
        if row_mapping is None:
            continue
        npi_value = row_mapping.get("npi_code") or row_mapping.get("npi")
        key_value = (
            row_mapping.get("_geo_office_key") or row_mapping.get("address_key")
            if use_office_identity
            else row_mapping.get("address_key")
        )
        distance_value = row_mapping.get("cursor_distance_meters")
        if npi_value is None or key_value is None:
            continue
        batch_identities.add((int(npi_value), str(key_value).lower()))
        if distance_value is not None:
            last_cursor = (
                float(distance_value),
                int(npi_value),
                str(key_value),
            )
    return batch_identities, last_cursor


_NATIVE_NEARBY_SQL_TEMPLATE = """
WITH page_geo AS MATERIALIZED (
    SELECT {npi_column} AS npi_code,
           a.address_key,
           {address_key_columns},
           Geography(
               ST_MakePoint(
                   (a.long)::double precision,
                   (a.lat)::double precision
               )
           ) <-> Geography(
               ST_MakePoint(
                   CAST(:in_long AS double precision),
                   CAST(:in_lat AS double precision)
               )
           ) AS cursor_distance_meters
      FROM {page_from_sql}
     WHERE ST_DWithin(
               Geography(
                   ST_MakePoint(
                       (a.long)::double precision,
                       (a.lat)::double precision
                   )
               ),
               Geography(
                   ST_MakePoint(
                       CAST(:in_long AS double precision),
                       CAST(:in_lat AS double precision)
                   )
               ),
               :radius * 1609.34
           )
       AND a.lat IS NOT NULL
       AND a.long IS NOT NULL
       AND a.address_key IS NOT NULL
       {taxonomy_where}
       {geo_precision_clause}
       {geo_type_clause}
       {extra_clause}{ilike_clause}{provider_exists_clause}{cursor_clause}
     ORDER BY Geography(
                  ST_MakePoint(
                      (a.long)::double precision,
                      (a.lat)::double precision
                  )
              ) <-> Geography(
                  ST_MakePoint(
                      CAST(:in_long AS double precision),
                      CAST(:in_lat AS double precision)
                  )
              ) ASC,
              a.npi ASC,
              a.address_key ASC,
              {inner_score_order}CASE a.type
                  WHEN 'primary' THEN 0
                  WHEN 'practice' THEN 1
                  WHEN 'site' THEN 2
                  WHEN 'secondary' THEN 3
                  ELSE 9
              END ASC,
              {row_tiebreaker}
        LIMIT :limit
),
sub_s AS MATERIALIZED (
    SELECT page_geo.npi_code,
           ROUND(
               CAST(
                   ST_Distance(
                       Geography(
                           ST_MakePoint(
                               (a.long)::double precision,
                               (a.lat)::double precision
                           )
                       ),
                       Geography(
                           ST_MakePoint(
                               CAST(:in_long AS double precision),
                               CAST(:in_lat AS double precision)
                           )
                       )
                   ) / 1609.34 AS NUMERIC
               ),
               2
           ) AS distance,
           page_geo.cursor_distance_meters,
           a.*,
           d.*
      FROM page_geo
      JOIN LATERAL (
          SELECT a.*
            FROM {address_table_sql} AS a
           WHERE a.npi = page_geo.npi_code{address_key_join}
          OFFSET 0
      ) AS a ON TRUE
      JOIN mrf.npi AS d ON d.npi = page_geo.npi_code
)
SELECT sub_s.*, taxonomy.*, nucc.display_name AS taxonomy_display
  FROM sub_s
  LEFT JOIN mrf.npi_taxonomy AS taxonomy ON sub_s.npi_code = taxonomy.npi
  LEFT JOIN mrf.nucc_taxonomy AS nucc
    ON nucc.code = taxonomy.healthcare_provider_taxonomy_code
 ORDER BY sub_s.cursor_distance_meters ASC,
          sub_s.npi_code ASC,
          sub_s.address_key ASC,
          {outer_score_order}CASE sub_s.type
              WHEN 'primary' THEN 0
              WHEN 'practice' THEN 1
              WHEN 'site' THEN 2
              WHEN 'secondary' THEN 3
              ELSE 9
          END ASC,
          {outer_row_tiebreaker};
"""


_NATIVE_NEARBY_COUNT_SOURCE_TEMPLATE = """
  FROM {address_table_sql} AS a
  JOIN mrf.npi AS d ON d.npi = a.npi
 WHERE ST_DWithin(
           Geography(
               ST_MakePoint(
                   (a.long)::double precision,
                   (a.lat)::double precision
               )
           ),
           Geography(
               ST_MakePoint(
                   CAST(:in_long AS double precision),
                   CAST(:in_lat AS double precision)
               )
           ),
           :radius * 1609.34
       )
   AND a.lat IS NOT NULL
   AND a.long IS NOT NULL
   AND a.address_key IS NOT NULL
   {taxonomy_where}
   {geo_precision_clause}
   {geo_type_clause}
   {bbox_clause}
   {extra_clause}{ilike_clause}"""


def _po_bbox_primary_taxonomy_ctes(nearby: NearbySqlQuery) -> str:
    """Narrow bbox candidate NPIs by primary taxonomy before lateral heap hydration."""
    codes_expr = (
        "CAST(:_resolved_taxonomy_codes AS text[])"
        if nearby.use_resolved_taxonomy_arrays
        else f"ARRAY(SELECT code FROM mrf.nucc_taxonomy WHERE {nearby.taxonomy_conditions})"
    )
    # Appending '' preserves NULL semantics while steering PG to a single-probe index-only scan on
    # (npi, healthcare_provider_taxonomy_code) WHERE primary='Y' instead of N array index descents.
    return f"""_po_bbox_npis AS MATERIALIZED (
    SELECT DISTINCT npi FROM _po_bbox_keys ORDER BY npi
),
_po_bbox_tax_npis AS MATERIALIZED (
    SELECT _bn.npi
      FROM _po_bbox_npis AS _bn
      CROSS JOIN LATERAL (
          SELECT 1
            FROM mrf.npi_taxonomy AS provider_taxonomy
           WHERE provider_taxonomy.npi = _bn.npi
             AND (provider_taxonomy.healthcare_provider_taxonomy_code || '') = ANY ({codes_expr})
             AND UPPER(COALESCE(provider_taxonomy.healthcare_provider_primary_taxonomy_switch, '')) = 'Y'
           LIMIT 1
      ) AS _pt_ok
),
_po_bbox_candidates AS MATERIALIZED (
    SELECT _bk.npi, _bk.address_key
      FROM _po_bbox_keys AS _bk
      JOIN _po_bbox_tax_npis AS _bt ON _bt.npi = _bk.npi
),
"""


def _po_bbox_keys_cte(prefilter: PoBboxPrefilter, *, use_combined_name_probe: bool = False) -> str:
    """Build the index-only bounding-box candidate key CTE against the retained base heap."""
    confidence_line = f"\n       AND {prefilter.confidence_predicate_sql}" if prefilter.confidence_predicate_sql else ""
    probe_gate = ""
    inner_probe_gate = ""
    if use_combined_name_probe:
        inner_probe_gate = f"\n         AND {COMBINED_NAME_PROBE_GATE_SQL}"
        probe_gate = (
            f"\n       AND {COMBINED_NAME_PROBE_GATE_SQL}"
            f"\n       AND ((SELECT n FROM _combined_name_probe_count) > {_MAX_NETWORK_NAME_PROBE_NPIS}"
            " OR b.npi = ANY(ARRAY(SELECT npi FROM _combined_name_probe)))"
        )
    # Materializing the covering (lat, long) bbox scan separately prevents PG from abandoning the
    # Index Only Scan for a lossy Parallel Bitmap Heap Scan when joining against PO evidence.
    scan_cte = f"""_po_bbox_scan AS MATERIALIZED (
    SELECT b.npi, b.address_key
      FROM {prefilter.physical_base_sql} AS b
     WHERE b.lat BETWEEN :_po_bbox_min_lat AND :_po_bbox_max_lat
       AND b.long BETWEEN :_po_bbox_min_long AND :_po_bbox_max_long
       AND b.lat IS NOT NULL
       AND b.long IS NOT NULL
       AND b.npi IS NOT NULL
       AND b.address_key IS NOT NULL
       AND COALESCE(b.address_precision, '') <> 'city_zip'
       AND b.type IN ('primary', 'secondary', 'practice', 'site'){confidence_line}{probe_gate}
),
"""
    if prefilter.evidence_relation_sql and prefilter.network_ids_expr_sql:
        return (
            f"{scan_cte}"
            f"""_po_bbox_ev AS MATERIALIZED (
    SELECT DISTINCT
        _po.network_id,
        CASE
            WHEN _po.provider_id ~ '^[0-9]{{10}}$' THEN _po.provider_id::bigint
        END AS npi
      FROM {prefilter.evidence_relation_sql} AS _po
     WHERE _po.network_id = ANY({prefilter.network_ids_expr_sql})
       AND _po.provider_system = 'npi'{inner_probe_gate}
       AND _po.provider_id ~ '^[0-9]{{10}}$'
),
_po_bbox_hits AS MATERIALIZED (
    SELECT DISTINCT b.npi, b.address_key, _pe.network_id
      FROM _po_bbox_scan AS b
      JOIN _po_bbox_ev AS _pe ON _pe.npi = b.npi
),
_po_bbox_keys AS MATERIALIZED (
    SELECT DISTINCT npi, address_key FROM _po_bbox_hits
),
"""
        )
    return (
        f"{scan_cte}"
        f"""_po_bbox_keys AS MATERIALIZED (
    SELECT DISTINCT b.npi, b.address_key
      FROM _po_bbox_scan AS b
     WHERE {prefilter.evidence_probe_sql}
),
"""
    )


def _po_bbox_eligible_geo_cte(
    nearby: NearbySqlQuery,
    *,
    spatial_first: bool = False,
    cursor_bounded: bool = False,
    use_combined_name_probe: bool = False,
) -> str:
    """Narrow retained unified base rows through the covering (lat, long) index before heap hydration."""
    prefilter = nearby.po_bbox_prefilter
    if prefilter is None:
        raise ValueError("po_bbox_prefilter is required")
    preceding = _po_bbox_keys_cte(prefilter, use_combined_name_probe=use_combined_name_probe)
    defer_primary = nearby.use_taxonomy_filter and nearby.primary_only
    candidate_from = "_po_bbox_keys AS _bk"
    if defer_primary:
        preceding += _po_bbox_primary_taxonomy_ctes(nearby)
        candidate_from = "_po_bbox_candidates AS _bk"
    taxonomy_where = _taxonomy_filter_where(
        nearby,
        on_search=False,
        spatial_first=spatial_first,
        defer_primary_exists=defer_primary,
    )
    geo_source = (
        f"{candidate_from}\n"
        "      CROSS JOIN LATERAL (\n"
        "          SELECT a.*\n"
        f"            FROM {nearby.address_table_sql} AS a\n"
        "           WHERE a.address_key = _bk.address_key\n"
        "             AND a.npi = _bk.npi\n"
        "             AND a.address_key IS NOT NULL\n"
        "             AND a.type IN ('primary', 'secondary', 'practice', 'site')\n"
        "          OFFSET 0\n"
        "      ) AS a\n"
        "      JOIN mrf.npi AS d ON d.npi = a.npi"
    )
    filters = f"""
       AND a.lat IS NOT NULL
       AND a.long IS NOT NULL
       AND a.address_key IS NOT NULL{taxonomy_where}
       {nearby.geo_precision_clause}
       {nearby.geo_type_clause}
       {nearby.extra_clause}{nearby.ilike_clause}"""
    radius = f"LEAST({_GEO_RADIUS}, {_PAGE_EDGE} * 1.01)" if cursor_bounded else _GEO_RADIUS
    return _eligible_geo_cte_sql(
        nearby,
        npi_column="d.npi",
        geo_source=geo_source,
        filters=filters,
        radius=radius,
        preceding_ctes=preceding,
    )


def _po_evidence_narrowing_cte(nearby: NearbySqlQuery, prefilter: PoEvidencePrefilter) -> tuple[str, str]:
    """Narrow bounded PO evidence NPIs by primary taxonomy and simple provider predicates before address lookup."""
    has_primary_taxonomy = nearby.use_taxonomy_filter and nearby.primary_only
    if not has_primary_taxonomy and not prefilter.npi_filter_sql:
        return "", "_po_ev_npis AS _pk"
    provider_join = "\n      JOIN mrf.npi AS d ON d.npi = _pn.npi" if prefilter.npi_filter_sql else ""
    provider_where = f"\n     WHERE TRUE{prefilter.npi_filter_sql}" if prefilter.npi_filter_sql else ""
    taxonomy_join = ""
    if has_primary_taxonomy:
        codes_expr = (
            "CAST(:_resolved_taxonomy_codes AS text[])"
            if nearby.use_resolved_taxonomy_arrays
            else f"ARRAY(SELECT code FROM mrf.nucc_taxonomy WHERE {nearby.taxonomy_conditions})"
        )
        # Appending '' preserves NULL semantics while steering PG to a single-probe index-only scan on
        # (npi, healthcare_provider_taxonomy_code) WHERE primary='Y' instead of N array index descents.
        taxonomy_join = (
            "\n      CROSS JOIN LATERAL (\n"
            "          SELECT 1\n"
            "            FROM mrf.npi_taxonomy AS provider_taxonomy\n"
            "           WHERE provider_taxonomy.npi = _pn.npi\n"
            f"             AND (provider_taxonomy.healthcare_provider_taxonomy_code || '') = ANY ({codes_expr})\n"
            "             AND UPPER(COALESCE(provider_taxonomy.healthcare_provider_primary_taxonomy_switch, '')) = 'Y'\n"
            "           LIMIT 1\n"
            "      ) AS _pt_ok"
        )
    cap = prefilter.narrowed_cap
    limit_line = f"\n     LIMIT {cap + 1}" if cap is not None else ""
    count_cte = (
        f"_po_ev_candidates_count AS MATERIALIZED (\n    SELECT {_po_ev_candidates_count_expr(prefilter)} AS n\n),\n"
        if cap is not None
        else ""
    )
    if has_primary_taxonomy and prefilter.npi_filter_sql:
        # Filter selective primary taxonomy before touching mrf.npi heap rows.
        from_clause = (
            "(\n"
            "          SELECT _pn.npi\n"
            f"            FROM _po_ev_npis AS _pn{taxonomy_join}\n"
            "          OFFSET 0\n"
            f"      ) AS _pn{provider_join}"
        )
    else:
        from_clause = f"_po_ev_npis AS _pn{provider_join}{taxonomy_join}"
    cte_sql = (
        "_po_ev_candidates AS MATERIALIZED (\n"
        "    SELECT _pn.npi\n"
        f"      FROM {from_clause}{provider_where}{limit_line}\n"
        f"),\n{count_cte}"
    )
    return cte_sql, "_po_ev_candidates AS _pk"


def _po_ev_candidates_count_expr(prefilter: PoEvidencePrefilter) -> str:
    """Count narrowed candidates, reporting overflow (cap + 1) without narrowing when raw evidence exceeds its cap."""
    count_sql = "(SELECT COUNT(*) FROM _po_ev_candidates)"
    if prefilter.raw_cap is None or prefilter.narrowed_cap is None:
        return count_sql
    overflow = prefilter.narrowed_cap + 1
    return f"CASE WHEN (SELECT n FROM _po_ev_raw_count) > {prefilter.raw_cap} THEN {overflow} ELSE {count_sql} END"


def _po_ev_npis_cte(prefilter: PoEvidencePrefilter, *, use_combined_name_probe: bool) -> str:
    """Return the evidence NPI CTE, optionally raw-capped and gated by the shared combined name probe."""
    preceding, source_sql = "", f"({prefilter.evidence_npis_sql})"
    if prefilter.raw_cap is not None and prefilter.raw_rows_sql:
        raw_body = (
            f"SELECT _raw_ev.npi FROM ({prefilter.raw_rows_sql}) AS _raw_ev\n     WHERE {COMBINED_NAME_PROBE_GATE_SQL}"
            if use_combined_name_probe
            else prefilter.raw_rows_sql
        )
        preceding = (
            f"_po_ev_raw AS MATERIALIZED (\n    {raw_body}\n     LIMIT {prefilter.raw_cap + 1}\n),\n"
            "_po_ev_raw_count AS MATERIALIZED (\n    SELECT COUNT(*) AS n FROM _po_ev_raw\n),\n"
        )
        source_sql = (
            f"(SELECT DISTINCT npi FROM _po_ev_raw WHERE (SELECT n FROM _po_ev_raw_count) <= {prefilter.raw_cap})"
        )
    if not use_combined_name_probe:
        return (
            f"{preceding}_po_ev_npis AS MATERIALIZED (\n"
            f"    SELECT _ev_raw.npi FROM {source_sql} AS _ev_raw ORDER BY _ev_raw.npi\n),\n"
        )
    return (
        f"{preceding}_po_ev_npis AS MATERIALIZED (\n"
        f"    SELECT _ev_raw.npi FROM {source_sql} AS _ev_raw\n"
        f"     WHERE {COMBINED_NAME_PROBE_GATE_SQL}\n"
        f"       AND ((SELECT n FROM _combined_name_probe_count) > {_MAX_NETWORK_NAME_PROBE_NPIS}"
        " OR _ev_raw.npi = ANY(ARRAY(SELECT npi FROM _combined_name_probe)))\n"
        "     ORDER BY _ev_raw.npi\n"
        "),\n"
    )


def _po_evidence_eligible_geo_cte(
    nearby: NearbySqlQuery,
    *,
    spatial_first: bool = False,
    cursor_bounded: bool = False,
    use_combined_name_probe: bool = False,
    relation_name: str = _NATIVE_GEO_RELATION,
) -> str:
    """Drive retained-base PO geo from bounded evidence NPIs via the NPI address index."""
    prefilter = nearby.po_evidence_prefilter
    if prefilter is None:
        raise ValueError("po_evidence_prefilter is required")
    narrow_cte, candidate_from = _po_evidence_narrowing_cte(nearby, prefilter)
    preceding = _po_ev_npis_cte(prefilter, use_combined_name_probe=use_combined_name_probe) + narrow_cte
    defer_primary = nearby.use_taxonomy_filter and nearby.primary_only
    taxonomy_where = _taxonomy_filter_where(
        nearby,
        on_search=False,
        spatial_first=spatial_first,
        defer_primary_exists=defer_primary,
    )
    geo_source = (
        f"{candidate_from}\n"
        "      CROSS JOIN LATERAL (\n"
        "          SELECT a.*\n"
        f"            FROM {nearby.address_table_sql} AS a\n"
        f"           WHERE {prefilter.npi_lookup_predicate_sql}\n"
        "          OFFSET 0\n"
        "      ) AS a\n"
        "      JOIN mrf.npi AS d ON d.npi = a.npi"
    )
    filters = f"""
       AND a.npi = _pk.npi
       AND a.lat IS NOT NULL
       AND a.long IS NOT NULL
       AND a.address_key IS NOT NULL{taxonomy_where}
       {nearby.geo_precision_clause}
       {nearby.geo_type_clause}
       {nearby.extra_clause}{nearby.ilike_clause}"""
    radius = f"LEAST({_GEO_RADIUS}, {_PAGE_EDGE} * 1.01)" if cursor_bounded else _GEO_RADIUS
    return _eligible_geo_cte_sql(
        nearby,
        npi_column="d.npi",
        geo_source=geo_source,
        filters=filters,
        radius=radius,
        preceding_ctes=preceding,
        relation_name=relation_name,
    )


_PO_EV_GEO_RELATION = "_po_ev_eligible_geo"
_PO_SPATIAL_GEO_RELATION = "_po_sp_eligible_geo"


def _po_gated_evidence_geo_cte(po_base: NearbySqlQuery, **geo_flags: bool) -> str:
    """Run evidence-first PO geo when narrowed NPIs fit the cap, else the spatial scan; exactly one arm executes."""
    prefilter = po_base.po_evidence_prefilter
    if prefilter is None or prefilter.narrowed_cap is None:
        raise ValueError("po_evidence_prefilter with narrowed_cap is required")
    evidence_cte = _po_evidence_eligible_geo_cte(po_base, relation_name=_PO_EV_GEO_RELATION, **geo_flags)
    spatial_extra = po_base.extra_clause
    if prefilter.spatial_fallback_probe_sql and prefilter.spatial_fallback_probe_sql not in spatial_extra:
        spatial_extra = f"{spatial_extra}{prefilter.spatial_fallback_probe_sql}"
    spatial_cte = _native_eligible_geo_cte(
        replace(po_base, extra_clause=spatial_extra, po_evidence_prefilter=None),
        relation_name=_PO_SPATIAL_GEO_RELATION,
        **geo_flags,
    )
    # Gating the arm consumers keeps the unchosen materialized arm from ever being pulled (zero work).
    count = "(SELECT n FROM _po_ev_candidates_count)"
    return (
        f"{evidence_cte},\n{spatial_cte},\n{_NATIVE_GEO_RELATION} AS MATERIALIZED (\n"
        f"    SELECT * FROM {_PO_EV_GEO_RELATION} WHERE {count} <= {prefilter.narrowed_cap}\n"
        "    UNION ALL\n"
        f"    SELECT * FROM {_PO_SPATIAL_GEO_RELATION} WHERE {count} > {prefilter.narrowed_cap}\n)"
    )


def _po_branch_eligible_geo_cte(
    po_base: NearbySqlQuery,
    *,
    spatial_first: bool = False,
    cursor_bounded: bool = False,
    use_combined_name_probe: bool = False,
) -> str:
    if not po_base.search_table_sql:
        if po_base.po_evidence_prefilter is not None and po_base.po_evidence_prefilter.narrowed_cap is not None:
            return _po_gated_evidence_geo_cte(
                po_base,
                spatial_first=spatial_first,
                cursor_bounded=cursor_bounded,
                use_combined_name_probe=use_combined_name_probe,
            )
        if po_base.po_evidence_prefilter is not None:
            return _po_evidence_eligible_geo_cte(
                po_base,
                spatial_first=spatial_first,
                cursor_bounded=cursor_bounded,
                use_combined_name_probe=use_combined_name_probe,
            )
        if po_base.po_bbox_prefilter is not None:
            return _po_bbox_eligible_geo_cte(
                po_base,
                spatial_first=spatial_first,
                cursor_bounded=cursor_bounded,
                use_combined_name_probe=use_combined_name_probe,
            )
    return _native_eligible_geo_cte(
        po_base,
        spatial_first=spatial_first,
        cursor_bounded=cursor_bounded,
        use_combined_name_probe=use_combined_name_probe,
    )


def _combined_po_geo_body(
    po_branch: NearbySqlQuery,
    row_keys: tuple[str, ...],
    key_cols: str,
    *,
    spatial_first: bool = False,
    cursor_bounded: bool = False,
    use_combined_name_probe: bool = False,
) -> str:
    """Build the provider-only CTE body for combined office + PO geo search."""
    po_spatial_scope = po_branch.po_spatial_scope
    if po_spatial_scope is not None:
        from api.network_provider_only_scope import spatial_eligible_po_npis_ctes_sql

        po_base = replace(po_branch, combined_po_branch=None, po_spatial_scope=None, plan_member_sql=None)
        po_inner = _po_branch_eligible_geo_cte(
            po_base,
            spatial_first=spatial_first,
            cursor_bounded=cursor_bounded,
            use_combined_name_probe=use_combined_name_probe,
        )
        has_bbox_hits = (
            not po_base.search_table_sql
            and po_base.po_evidence_prefilter is None
            and po_base.po_bbox_prefilter is not None
            and bool(po_base.po_bbox_prefilter.evidence_relation_sql)
            and bool(po_base.po_bbox_prefilter.network_ids_expr_sql)
        )
        po_filter_ctes = spatial_eligible_po_npis_ctes_sql(
            po_spatial_scope,
            spatial_cte_name=_NATIVE_GEO_RELATION,
            npi_column="npi_code",
            output_cte_name="_po_eligible_spatial_npis",
            hits_cte_name="_po_bbox_hits" if has_bbox_hits else None,
        )
        prefixed_keys = ", ".join(f"_s._geo_address_{col}" for col in row_keys)
        return (
            f"WITH {po_inner},\n{po_filter_ctes}\n"
            f"    SELECT _s.npi_code, _s.address_key, _s.cursor_distance_meters, "
            f"{prefixed_keys}, 1 AS _geo_arm\n"
            f"      FROM {_NATIVE_GEO_RELATION} AS _s\n"
            "     WHERE _s.npi_code IN (SELECT npi FROM _po_eligible_spatial_npis)"
        )
    po_base = replace(po_branch, combined_po_branch=None, po_spatial_scope=None)
    po_inner = _po_branch_eligible_geo_cte(
        po_base,
        spatial_first=spatial_first,
        cursor_bounded=cursor_bounded,
        use_combined_name_probe=use_combined_name_probe,
    )
    return (
        f"WITH {po_inner}\n"
        f"    SELECT npi_code, address_key, cursor_distance_meters, {key_cols}, 1 AS _geo_arm\n"
        f"      FROM {_NATIVE_GEO_RELATION}"
    )


def _shared_combined_name_predicates(
    office_nearby: NearbySqlQuery, po_branch: NearbySqlQuery
) -> tuple[str, str, str] | None:
    """Return ``(office_a_extra, po_a_extra, provider_predicates)`` when both combined branches share a trigram name probe."""
    if not office_nearby.ilike_clause or not office_nearby.name_has_trigram or office_nearby.search_provider_facts:
        return None
    if po_branch.ilike_clause != office_nearby.ilike_clause:
        return None
    office_split = _split_provider_filters(
        office_nearby.search_extra_clause if office_nearby.search_table_sql else office_nearby.extra_clause,
        office_nearby.ilike_clause,
    )
    po_split = _split_provider_filters(
        po_branch.search_extra_clause if po_branch.search_table_sql else po_branch.extra_clause,
        po_branch.ilike_clause,
    )
    if office_split is None or po_split is None or office_split[1] != po_split[1] or not office_split[1].strip():
        return None
    return office_split[0], po_split[0], office_split[1]


def _combined_office_geo_arm(
    office_nearby: NearbySqlQuery,
    key_cols: str,
    *,
    spatial_first: bool,
    cursor_bounded: bool,
    use_probe: bool,
) -> tuple[str, str]:
    office_inner = (
        _po_branch_eligible_geo_cte(
            office_nearby,
            spatial_first=spatial_first,
            cursor_bounded=cursor_bounded,
            use_combined_name_probe=use_probe,
        )
        if _has_po_retained_prefilter(office_nearby)
        else _native_eligible_geo_cte(
            office_nearby,
            spatial_first=spatial_first,
            cursor_bounded=cursor_bounded,
            use_combined_name_probe=use_probe,
        )
    )
    cte_sql = f"""_office_eligible_geo AS MATERIALIZED (
    WITH {office_inner}
    SELECT npi_code, address_key, cursor_distance_meters, {key_cols}, 0 AS _geo_arm
      FROM {_NATIVE_GEO_RELATION}
)"""
    return cte_sql, "SELECT * FROM _office_eligible_geo"


def _combined_extra_geo_arms(
    extra_branches: Sequence[NearbySqlQuery],
    key_cols: str,
    *,
    spatial_first: bool,
    cursor_bounded: bool,
) -> tuple[list[str], list[str]]:
    arm_ctes: list[str] = []
    arm_selects: list[str] = []
    for offset, extra_branch in enumerate(extra_branches):
        arm_id = 2 + offset
        cte_name = f"_extra_eligible_geo_{arm_id}"
        branch_base = replace(
            extra_branch,
            combined_po_branch=None,
            po_spatial_scope=None,
            extra_geo_branches=(),
            skip_primary_branch=False,
        )
        branch_inner = _po_branch_eligible_geo_cte(
            branch_base,
            spatial_first=spatial_first,
            cursor_bounded=cursor_bounded,
            use_combined_name_probe=False,
        )
        arm_ctes.append(
            f"""{cte_name} AS MATERIALIZED (
    WITH {branch_inner}
    SELECT npi_code, address_key, cursor_distance_meters, {key_cols}, {arm_id} AS _geo_arm
      FROM {_NATIVE_GEO_RELATION}
)"""
        )
        arm_selects.append(f"SELECT * FROM {cte_name}")
    return arm_ctes, arm_selects


def _empty_combined_geo_cte(row_keys: tuple[str, ...]) -> str:
    empty_keys = ", ".join(f"NULL::text AS _geo_address_{col}" for col in row_keys)
    return f"""{_NATIVE_GEO_RELATION} AS MATERIALIZED (
    SELECT NULL::bigint AS npi_code,
           NULL::uuid AS address_key,
           NULL::double precision AS cursor_distance_meters,
           {empty_keys},
           0::integer AS _geo_arm
     WHERE FALSE
)"""


def _combined_po_geo_arm(
    po_branch: NearbySqlQuery,
    row_keys: tuple[str, ...],
    key_cols: str,
    *,
    spatial_first: bool,
    cursor_bounded: bool,
    use_probe: bool,
) -> tuple[str, str]:
    po_body = _combined_po_geo_body(
        po_branch,
        row_keys,
        key_cols,
        spatial_first=spatial_first,
        cursor_bounded=cursor_bounded,
        use_combined_name_probe=use_probe,
    )
    return f"_po_eligible_geo AS MATERIALIZED (\n    {po_body}\n)", "SELECT * FROM _po_eligible_geo"


def _collect_combined_geo_arms(
    nearby: NearbySqlQuery,
    office_nearby: NearbySqlQuery,
    row_keys: tuple[str, ...],
    key_cols: str,
    *,
    spatial_first: bool,
    cursor_bounded: bool,
    use_probe: bool,
) -> tuple[list[str], list[str]]:
    """Collect materialized arm CTEs and UNION ALL select fragments for combined geo search."""
    arm_ctes: list[str] = []
    arm_selects: list[str] = []
    if not nearby.skip_primary_branch:
        office_cte, office_select = _combined_office_geo_arm(
            office_nearby, key_cols, spatial_first=spatial_first, cursor_bounded=cursor_bounded, use_probe=use_probe
        )
        arm_ctes.append(office_cte)
        arm_selects.append(office_select)
    if nearby.combined_po_branch is not None:
        po_cte, po_select = _combined_po_geo_arm(
            nearby.combined_po_branch,
            row_keys,
            key_cols,
            spatial_first=spatial_first,
            cursor_bounded=cursor_bounded,
            use_probe=use_probe,
        )
        arm_ctes.append(po_cte)
        arm_selects.append(po_select)
    extra_ctes, extra_selects = _combined_extra_geo_arms(
        nearby.extra_geo_branches, key_cols, spatial_first=spatial_first, cursor_bounded=cursor_bounded
    )
    arm_ctes.extend(extra_ctes)
    arm_selects.extend(extra_selects)
    return arm_ctes, arm_selects


def _combined_eligible_geo_cte(
    nearby: NearbySqlQuery,
    *,
    spatial_first: bool = False,
    cursor_bounded: bool = False,
) -> str:
    """Combine explicit-office, provider-only, and custom-network geo branches before deduping and paging."""
    if not nearby.has_multi_branches:
        raise ValueError("combined_po_branch or extra_geo_branches is required")
    office_nearby = replace(
        nearby, combined_po_branch=None, po_spatial_scope=None, extra_geo_branches=(), skip_primary_branch=False
    )
    row_keys = _address_row_key_columns(office_nearby.address_table_sql)
    key_cols = ", ".join(f"_geo_address_{col}" for col in row_keys)
    key_order = ", ".join(f"_geo_address_{col} ASC" for col in row_keys)
    shared_name = (
        _shared_combined_name_predicates(office_nearby, nearby.combined_po_branch)
        if (not nearby.skip_primary_branch and nearby.combined_po_branch is not None and not nearby.extra_geo_branches)
        else None
    )
    probe_ctes = combined_name_probe_ctes_sql(shared_name[2]) if shared_name is not None else ""
    arm_ctes, arm_selects = _collect_combined_geo_arms(
        nearby,
        office_nearby,
        row_keys,
        key_cols,
        spatial_first=spatial_first,
        cursor_bounded=cursor_bounded,
        use_probe=shared_name is not None,
    )
    if not arm_selects:
        return _empty_combined_geo_cte(row_keys)
    cte_prefix = probe_ctes + ",\n".join(arm_ctes) + ",\n"
    union_arms = "\n          UNION ALL\n          ".join(arm_selects)
    return f"""{cte_prefix}{_NATIVE_GEO_RELATION} AS MATERIALIZED (
    SELECT DISTINCT ON (npi_code, address_key)
           npi_code, address_key, cursor_distance_meters, {key_cols}, _geo_arm
      FROM (
          {union_arms}
      ) AS _combined_geo
     ORDER BY npi_code ASC, address_key ASC, _geo_arm ASC, cursor_distance_meters ASC, {key_order}
)"""


def _combined_nearby_page_sql(
    nearby: NearbySqlQuery,
    cursor_clause: str,
    *,
    cursor_bounded: bool = False,
) -> str:
    """Build one native first or cursor page over combined office and provider-only branches."""
    eligible_cte = _combined_eligible_geo_cte(nearby, spatial_first=False, cursor_bounded=cursor_bounded)
    edge_clause = f"\n       AND a.cursor_distance_meters <= {_PAGE_EDGE}" if cursor_bounded else ""
    total_select = (
        f",\n       (SELECT COUNT(*) FROM {_NATIVE_GEO_RELATION}) AS _geo_total" if nearby.include_total else ""
    )
    page_geo_cte = f"""page_geo AS MATERIALIZED (
    SELECT a.*,
           ROW_NUMBER() OVER (ORDER BY a.cursor_distance_meters ASC, a.npi_code ASC, a.address_key ASC) AS _geo_page_position
      FROM {_NATIVE_GEO_RELATION} AS a
     WHERE TRUE{cursor_clause}{edge_clause}
     ORDER BY a.cursor_distance_meters ASC, a.npi_code ASC, a.address_key ASC
     LIMIT :limit
)"""
    return f"""WITH {eligible_cte},
{page_geo_cte},
{_hydrated_geo_cte(None, nearby)}
SELECT hydrated_geo.*, taxonomy.*, nucc.display_name AS taxonomy_display{total_select}
  FROM hydrated_geo
  LEFT JOIN mrf.npi_taxonomy AS taxonomy ON hydrated_geo.npi_code = taxonomy.npi
  LEFT JOIN mrf.nucc_taxonomy AS nucc
    ON nucc.code = taxonomy.healthcare_provider_taxonomy_code
 ORDER BY hydrated_geo._geo_page_position ASC,
          hydrated_geo.npi_code ASC,
          hydrated_geo.address_key ASC"""


def _native_cursor_page(nearby: NearbySqlQuery, cursor_clause: str, cursor_bounded: bool) -> str:
    """Dedupe eligible aliases before the cursor; a bounded disc keeps that cheap near the centre only."""
    edge_clause = f"\n       AND a.cursor_distance_meters <= {_PAGE_EDGE}" if cursor_bounded else ""
    on_search = bool(nearby.search_table_sql)
    split = None
    if not nearby.has_inline_provider_facts and (
        not (on_search and nearby.search_provider_facts)
        or (_PROVIDER_COLUMN.search(nearby.search_extra_clause) and not search_scope_cte(nearby)[0])
    ):
        extra_src = nearby.search_extra_clause if on_search else nearby.extra_clause
        split = _split_provider_filters(extra_src, nearby.ilike_clause)
    cursor_key_col = nearby_cursor_key_column(nearby.use_office_identity)
    if split is not None:
        a_extra, provider_predicates = split
        can_defer_primary = (
            nearby.use_taxonomy_filter
            and nearby.primary_only
            and not nearby.search_provider_facts
            and not nearby.search_has_primary_taxonomy_array
        )
        eligible_cte = _native_eligible_geo_cte(
            replace(nearby, extra_clause=a_extra, ilike_clause=""),
            cursor_bounded=cursor_bounded,
            defer_provider_checks=True,
        )
        primary_check = _primary_taxonomy_exists_sql(nearby, npi_expr="ordered.npi_code") if can_defer_primary else ""
        page_geo_cte = f"""page_geo AS MATERIALIZED (
    SELECT ordered.*,
           ROW_NUMBER() OVER (ORDER BY ordered.cursor_distance_meters ASC, ordered.npi_code ASC, ordered.{cursor_key_col} ASC) AS _geo_page_position
      FROM (
          SELECT a.*
            FROM {_NATIVE_GEO_RELATION} AS a
           WHERE TRUE{cursor_clause}{edge_clause}
           ORDER BY a.cursor_distance_meters ASC, a.npi_code ASC, a.{cursor_key_col} ASC
           OFFSET 0
      ) AS ordered
     WHERE {_provider_exists_sql("ordered.npi_code", provider_predicates)}{primary_check}
     LIMIT :limit
)"""
    else:
        eligible_cte = _native_eligible_geo_cte(nearby, cursor_bounded=cursor_bounded)
        page_geo_cte = f"""page_geo AS MATERIALIZED (
    SELECT a.*,
           ROW_NUMBER() OVER (ORDER BY a.cursor_distance_meters ASC, a.npi_code ASC, a.{cursor_key_col} ASC) AS _geo_page_position
      FROM {_NATIVE_GEO_RELATION} AS a
     WHERE TRUE{cursor_clause}{edge_clause}
     ORDER BY a.cursor_distance_meters ASC, a.npi_code ASC, a.{cursor_key_col} ASC
     LIMIT :limit
)"""
    return f"""WITH {eligible_cte},
{page_geo_cte},
{_hydrated_geo_cte(None, nearby, use_office_public_distance=True)}
SELECT hydrated_geo.*, taxonomy.*, nucc.display_name AS taxonomy_display
  FROM hydrated_geo
  LEFT JOIN mrf.npi_taxonomy AS taxonomy ON hydrated_geo.npi_code = taxonomy.npi
  LEFT JOIN mrf.nucc_taxonomy AS nucc
    ON nucc.code = taxonomy.healthcare_provider_taxonomy_code
 ORDER BY hydrated_geo._geo_page_position ASC,
          hydrated_geo.npi_code ASC,
          hydrated_geo.address_key ASC"""


def _native_fallback_cursor_page(
    nearby: NearbySqlQuery,
    extra_clause: str,
    cursor_clause: str,
) -> str:
    """Paginate probed fallback entity_address_unified candidates via deduplicated native_eligible_geo."""
    scoped_nearby = replace(nearby, extra_clause=extra_clause, ilike_clause="", plan_member_sql=None)
    _npi_col, _geo_source, filters = _native_geo_source(scoped_nearby, defer_provider_checks=True)
    probed_source = (
        "UNNEST(CAST(:_probe_matched_npis AS bigint[])) AS named(npi)\n"
        "      CROSS JOIN LATERAL (\n"
        "          SELECT a.*\n"
        f"            FROM {nearby.address_table_sql} AS a\n"
        "           WHERE a.npi = named.npi\n"
        "          OFFSET 0\n"
        "      ) AS a"
    )
    eligible_cte = _eligible_geo_cte_sql(
        scoped_nearby,
        npi_column="a.npi",
        geo_source=probed_source,
        filters=filters,
        radius=_GEO_RADIUS,
        preceding_ctes="",
    )
    cursor_key_col = nearby_cursor_key_column(nearby.use_office_identity)
    page_geo_cte = f"""page_geo AS MATERIALIZED (
    SELECT a.*,
           ROW_NUMBER() OVER (ORDER BY a.cursor_distance_meters ASC, a.npi_code ASC, a.{cursor_key_col} ASC) AS _geo_page_position
      FROM {_NATIVE_GEO_RELATION} AS a
     WHERE TRUE{cursor_clause}
     ORDER BY a.cursor_distance_meters ASC, a.npi_code ASC, a.{cursor_key_col} ASC
     LIMIT :limit
)"""
    return f"""WITH {eligible_cte},
{page_geo_cte},
{_hydrated_geo_cte(None, scoped_nearby, use_office_public_distance=True)}
SELECT hydrated_geo.*, taxonomy.*, nucc.display_name AS taxonomy_display
  FROM hydrated_geo
  LEFT JOIN mrf.npi_taxonomy AS taxonomy ON hydrated_geo.npi_code = taxonomy.npi
  LEFT JOIN mrf.nucc_taxonomy AS nucc
    ON nucc.code = taxonomy.healthcare_provider_taxonomy_code
 ORDER BY hydrated_geo._geo_page_position ASC,
          hydrated_geo.npi_code ASC,
          hydrated_geo.address_key ASC"""


def _native_fallback_page(
    nearby: NearbySqlQuery,
    extra_clause: str,
    cursor_clause: str,
    *,
    probed_npis: bool = False,
) -> str:
    """Narrow fallback first-page candidates before hydrating wide address/NPI columns."""
    if re.fullmatch(r"[a-z_][a-z_0-9]*\.entity_address_unified", nearby.address_table_sql):
        zip_filter = _address_zip5_filter("a", nearby.address_table_sql, any_array=True)
        if f"AND {zip_filter}" in map(str.strip, extra_clause.splitlines()):
            extra_clause += (
                "\n          AND (cardinality(:zip_codes) <> 1 OR a.zip5 = ANY (:zip_codes) OR a.zip5 IS NULL)"
            )
    row_keys = _address_row_key_columns(nearby.address_table_sql)
    address_key_columns = ",\n           ".join(f"a.{column} AS _geo_address_{column}" for column in row_keys)
    address_key_join = "".join(f"\n       AND a.{column} = page_geo._geo_address_{column}" for column in row_keys)
    if probed_npis:
        npi_column, a_extra, ilike_clause, provider_exists_clause = "a.npi", extra_clause, "", ""
        page_from_sql = (
            "UNNEST(CAST(:_probe_matched_npis AS bigint[])) AS named(npi)\n"
            "      CROSS JOIN LATERAL (\n"
            "          SELECT a.*\n"
            f"            FROM {nearby.address_table_sql} AS a\n"
            "           WHERE a.npi = named.npi\n"
            "          OFFSET 0\n"
            "      ) AS a"
        )
    else:
        split = _split_provider_filters(extra_clause, nearby.ilike_clause)
        if split is not None:
            a_extra, provider_predicates = split
            npi_column, npi_join, ilike_clause = "a.npi", "", ""
            provider_exists_clause = f"\n       AND {_provider_exists_sql('a.npi', provider_predicates)}"
        else:
            a_extra, ilike_clause, provider_exists_clause = extra_clause, nearby.ilike_clause, ""
            npi_column, npi_join = _LIVE_NPI_SOURCE
        page_from_sql = f"{nearby.address_table_sql} AS a{npi_join}"
    return _NATIVE_NEARBY_SQL_TEMPLATE.format(
        npi_column=npi_column,
        page_from_sql=page_from_sql,
        address_key_columns=address_key_columns,
        address_key_join=address_key_join,
        taxonomy_where=_taxonomy_filter_where(nearby),
        geo_precision_clause=nearby.geo_precision_clause,
        geo_type_clause=nearby.geo_type_clause,
        extra_clause=a_extra,
        ilike_clause=ilike_clause,
        provider_exists_clause=provider_exists_clause,
        cursor_clause=cursor_clause,
        inner_score_order=_nearby_effective_score_order_sql(replace(nearby, search_table_sql=None), alias="a"),
        outer_score_order=_nearby_effective_score_order_sql(replace(nearby, search_table_sql=None), alias="sub_s"),
        row_tiebreaker=nearby_row_tiebreaker(nearby.address_table_sql),
        outer_row_tiebreaker=nearby_row_tiebreaker(nearby.address_table_sql, alias="sub_s"),
        address_table_sql=nearby.address_table_sql,
    )


def _has_po_retained_prefilter(nearby: NearbySqlQuery) -> bool:
    """True when a non-projected pure-PO query carries an evidence or covering-bbox prefilter."""
    return not nearby.search_table_sql and (
        nearby.po_evidence_prefilter is not None or nearby.po_bbox_prefilter is not None
    )


def _po_single_nearby_page_sql(
    nearby: NearbySqlQuery,
    cursor_clause: str,
    *,
    cursor_bounded: bool = False,
) -> str:
    """Build one native first or cursor page for a prefiltered pure provider-only geo query."""
    eligible_cte = _po_branch_eligible_geo_cte(nearby, spatial_first=False, cursor_bounded=cursor_bounded)
    edge_clause = f"\n       AND a.cursor_distance_meters <= {_PAGE_EDGE}" if cursor_bounded else ""
    total_select = (
        f",\n       (SELECT COUNT(*) FROM {_NATIVE_GEO_RELATION}) AS _geo_total"
        if nearby.include_total and not cursor_bounded
        else ""
    )
    cursor_key_col = nearby_cursor_key_column(nearby.use_office_identity)
    page_geo_cte = f"""page_geo AS MATERIALIZED (
    SELECT a.*,
           ROW_NUMBER() OVER (ORDER BY a.cursor_distance_meters ASC, a.npi_code ASC, a.{cursor_key_col} ASC) AS _geo_page_position
      FROM {_NATIVE_GEO_RELATION} AS a
     WHERE TRUE{cursor_clause}{edge_clause}
     ORDER BY a.cursor_distance_meters ASC, a.npi_code ASC, a.{cursor_key_col} ASC
     LIMIT :limit
)"""
    return f"""WITH {eligible_cte},
{page_geo_cte},
{_hydrated_geo_cte(None, nearby, use_office_public_distance=True)}
SELECT hydrated_geo.*, taxonomy.*, nucc.display_name AS taxonomy_display{total_select}
  FROM hydrated_geo
  LEFT JOIN mrf.npi_taxonomy AS taxonomy ON hydrated_geo.npi_code = taxonomy.npi
  LEFT JOIN mrf.nucc_taxonomy AS nucc
    ON nucc.code = taxonomy.healthcare_provider_taxonomy_code
 ORDER BY hydrated_geo._geo_page_position ASC,
          hydrated_geo.npi_code ASC,
          hydrated_geo.address_key ASC"""


def build_native_nearby_sql(
    nearby: NearbySqlQuery,
    *,
    cursor_clause: str = "",
    use_search_page: bool = False,
    legacy_page_clauses: tuple[str, str] | None = None,
    cursor_bounded: bool = False,
) -> str:
    """Keep initial KNN reads bounded and paginate canonical address identities.

    ``cursor_bounded`` dedupes only the disc within ``:page_edge_meters`` and returns the identities inside it.
    """
    if nearby.has_multi_branches:
        return _combined_nearby_page_sql(nearby, cursor_clause, cursor_bounded=cursor_bounded)
    if _has_po_retained_prefilter(nearby):
        return _po_single_nearby_page_sql(nearby, cursor_clause, cursor_bounded=cursor_bounded)
    if nearby.search_table_sql and use_search_page and not cursor_clause:
        return _native_search_page(nearby)
    if cursor_clause:
        return _native_cursor_page(
            nearby.with_legacy_plan_membership(legacy_page_clauses), cursor_clause, cursor_bounded
        )
    legacy_initial_clause, _ = legacy_page_clauses or (None, None)
    extra_clause = nearby.extra_clause if legacy_initial_clause is None else legacy_initial_clause
    return _native_fallback_page(nearby, extra_clause, cursor_clause)


def page_total(page_rows: Sequence[Any] | None) -> int | None:
    """Return the total that a page statement counted along with its rows."""
    total = getattr(page_rows[0], "_mapping", {}).get("_geo_total") if page_rows else None
    return None if total is None else int(total)


def resolved_page_total(
    carried_total: int | None,
    page_rows: Sequence[Any] | None,
    *,
    has_cursor: bool,
) -> int | None:
    """Resolve known total from cursor, page metadata, or an empty page-1 result."""
    known_total = carried_total if carried_total is not None else page_total(page_rows)
    if known_total is not None:
        return known_total
    if not has_cursor and page_rows is not None and not page_rows:
        return 0
    return None


_COMBINED_EDGE_MULTIPLIERS = (1, 4, 16)


async def _fetch_bounded_combined_po_batch(
    connection,
    nearby: NearbySqlQuery,
    cursor_clause: str,
    batch_parameters_by_name: dict[str, Any],
    page_options_by_name: Mapping[str, Any],
) -> Sequence[Any] | None:
    """Use an office-KNN bounded central disc for combined office + PO geo pages."""
    radius_meters = float(batch_parameters_by_name["radius"]) * 1609.34
    if cursor_clause and float(batch_parameters_by_name["cursor_distance_meters"]) > (
        BOUNDED_CONTINUATION_RADIUS_SHARE * radius_meters
    ):
        return None
    target_limit = int(batch_parameters_by_name["limit"])
    office_nearby = replace(
        nearby,
        combined_po_branch=None,
        po_spatial_scope=None,
        extra_geo_branches=(),
        skip_primary_branch=False,
    )
    edge_sql = build_nearby_page_edge_sql(
        office_nearby,
        legacy_page_clauses=page_options_by_name.get("legacy_page_clauses"),
        include_cursor=bool(cursor_clause),
    )
    bounded_sql = build_native_nearby_sql(
        nearby, cursor_clause=cursor_clause, cursor_bounded=True, **page_options_by_name
    )
    prev_edge_meters: float | None = None
    for multiplier in _COMBINED_EDGE_MULTIPLIERS:
        edge_params_by_name = {**batch_parameters_by_name, "limit": target_limit * multiplier}
        async with nearest_first_pages(connection, True):
            edge_rows = await connection.all(
                text(edge_sql), page_edge_share=2 * BOUNDED_CONTINUATION_RADIUS_SHARE, **edge_params_by_name
            )
        if not edge_rows or edge_rows[0][0] is None:
            return None
        page_edge_meters = min(max(float(edge_rows[0][0]), 1.0), radius_meters)
        if prev_edge_meters is not None and page_edge_meters <= prev_edge_meters:
            continue
        prev_edge_meters = page_edge_meters
        batch_rows = await connection.all(
            text(bounded_sql), page_edge_meters=page_edge_meters, **batch_parameters_by_name
        )
        identities, _ = nearby_batch_identities(batch_rows, use_office_identity=nearby.use_office_identity)
        if len(identities) >= target_limit:
            return batch_rows
    return None


async def _fetch_bounded_continuation_batch(
    connection,
    nearby: NearbySqlQuery,
    cursor_clause: str,
    batch_parameters_by_name: dict[str, Any],
    page_options_by_name: Mapping[str, Any],
) -> Sequence[Any] | None:
    """Try bounded central-disc continuation reads before falling back to a full-radius scan."""
    edge_sql = build_nearby_page_edge_sql(nearby, legacy_page_clauses=page_options_by_name.get("legacy_page_clauses"))
    for _attempt in range(_BOUNDED_CONTINUATION_ATTEMPTS):
        central_meters = BOUNDED_CONTINUATION_RADIUS_SHARE * float(batch_parameters_by_name["radius"]) * 1609.34
        if batch_parameters_by_name["cursor_distance_meters"] > central_meters:
            return None
        async with nearest_first_pages(connection, True):
            # Search past the central share so a batch that straddles it still finds its edge.
            edge_rows = await connection.all(
                text(edge_sql), page_edge_share=2 * BOUNDED_CONTINUATION_RADIUS_SHARE, **batch_parameters_by_name
            )
        if not edge_rows:
            return None
        page_edge_meters = float(edge_rows[0][0])
        bounded_sql = build_native_nearby_sql(
            nearby, cursor_clause=cursor_clause, cursor_bounded=True, **page_options_by_name
        )
        batch_rows = await connection.all(
            text(bounded_sql), page_edge_meters=page_edge_meters, **batch_parameters_by_name
        )
        if batch_rows:
            return batch_rows
        batch_parameters_by_name.update(_PAST_EVERY_IDENTITY, cursor_distance_meters=page_edge_meters)
    return None


async def _cached_probe_npis(
    connection,
    nearby: NearbySqlQuery,
    provider_predicates: str,
    batch_parameters_by_name: Mapping[str, object],
    cap: int,
    probe_cache_by_key: dict[tuple[str, int], list[int] | None] | None,
) -> list[int] | None:
    """Probe mrf.npi once per request batch loop; return [] on zero hits, list on <= cap, or None on > cap."""
    cache_key = (provider_predicates, cap)
    if probe_cache_by_key is not None and cache_key in probe_cache_by_key:
        return probe_cache_by_key[cache_key]
    probe_entries = await connection.all(
        text(name_probe_sql(nearby, provider_predicates=provider_predicates)),
        **batch_parameters_by_name,
        _name_probe_limit=cap + 1,
    )
    resolved_npis: list[int] | None
    if not probe_entries:
        resolved_npis = []
    elif len(probe_entries) <= cap:
        resolved_npis = extract_probe_npis(probe_entries)
    else:
        resolved_npis = None
    if probe_cache_by_key is not None:
        probe_cache_by_key[cache_key] = resolved_npis
    return resolved_npis


async def _try_network_name_probe_batch(
    connection,
    nearby: NearbySqlQuery,
    cursor_clause: str,
    batch_parameters_by_name: Mapping[str, object],
    clean_options_by_name: Mapping[str, Any],
    probe_cache_by_key: dict[tuple[str, int], list[int] | None] | None,
) -> Sequence[Any] | None:
    if nearby.search_provider_facts or not nearby.ilike_clause or not nearby.name_has_trigram or nearby.plan_member_sql:
        return None
    split = _split_provider_filters(nearby.extra_clause, nearby.ilike_clause)
    if split is None:
        return None
    a_extra, provider_predicates = split
    probed_npis = await _cached_probe_npis(
        connection,
        nearby,
        provider_predicates,
        batch_parameters_by_name,
        _MAX_NETWORK_NAME_PROBE_NPIS,
        probe_cache_by_key,
    )
    if probed_npis is None:
        return None
    if not probed_npis:
        return []
    probed_nearby = replace(
        nearby,
        extra_clause=a_extra + "\n          AND a.npi = ANY(CAST(:_probe_matched_npis AS bigint[]))",
        ilike_clause="",
    )
    probed_sql = build_native_nearby_sql(probed_nearby, cursor_clause=cursor_clause, **clean_options_by_name)
    return await connection.all(
        text(probed_sql),
        **batch_parameters_by_name,
        _probe_matched_npis=probed_npis,
    )


async def _try_fallback_name_probe_batch(
    connection,
    nearby: NearbySqlQuery,
    cursor_clause: str,
    batch_parameters_by_name: Mapping[str, object],
    clean_options_by_name: Mapping[str, Any],
    probe_cache_by_key: dict[tuple[str, int], list[int] | None] | None,
) -> Sequence[Any] | None:
    if (
        nearby.search_table_sql
        or not nearby.ilike_clause
        or not nearby.name_has_trigram
        or nearby.plan_member_sql
        or not re.fullmatch(r"[a-z_][a-z_0-9]*\.entity_address_unified", nearby.address_table_sql)
    ):
        return None
    legacy_initial_clause, legacy_continuation_clause = clean_options_by_name.get("legacy_page_clauses") or (None, None)
    selected_clause = legacy_continuation_clause if cursor_clause else legacy_initial_clause
    extra_clause = nearby.extra_clause if selected_clause is None else selected_clause
    split = _split_provider_filters(extra_clause, nearby.ilike_clause)
    if split is None:
        return None
    a_extra, provider_predicates = split
    cap = min(
        name_probe_cap(float(batch_parameters_by_name["radius"]), use_taxonomy_filter=nearby.use_taxonomy_filter),
        _MAX_FALLBACK_NAME_PROBE_NPIS,
    )
    probed_npis = await _cached_probe_npis(
        connection,
        nearby,
        provider_predicates,
        batch_parameters_by_name,
        cap,
        probe_cache_by_key,
    )
    if probed_npis is None:
        return None
    if not probed_npis:
        return []
    probed_sql = (
        _native_fallback_cursor_page(nearby, a_extra, cursor_clause)
        if cursor_clause
        else _native_fallback_page(nearby, a_extra, "", probed_npis=True)
    )
    return await connection.all(
        text(probed_sql),
        **batch_parameters_by_name,
        _probe_matched_npis=probed_npis,
    )


def _can_use_bounded_combined_po(nearby: NearbySqlQuery) -> bool:
    return (
        nearby.has_multi_branches
        and not nearby.skip_primary_branch
        and bool(nearby.search_table_sql)
        and not nearby.include_total
        and not nearby.ilike_clause
        and not nearby.use_office_identity
        and not nearby.count_distinct_npis
    )


async def _try_combined_po_name_probe_batch(
    connection,
    nearby: NearbySqlQuery,
    cursor_clause: str,
    batch_parameters_by_name: Mapping[str, object],
    clean_options_by_name: Mapping[str, Any],
    probe_cache_by_key: dict[tuple[str, int], list[int] | None] | None,
) -> Sequence[Any] | None:
    """Run one bounded mrf.npi name probe shared by both combined office + PO geo branches."""
    po_branch = nearby.combined_po_branch
    if po_branch is None:
        return None
    office_nearby = replace(nearby, combined_po_branch=None, po_spatial_scope=None)
    shared_name = _shared_combined_name_predicates(office_nearby, po_branch)
    if shared_name is None:
        return None
    office_a_extra, po_a_extra, provider_predicates = shared_name
    probed_npis = await _cached_probe_npis(
        connection,
        nearby,
        provider_predicates,
        batch_parameters_by_name,
        _MAX_NETWORK_NAME_PROBE_NPIS,
        probe_cache_by_key,
    )
    if probed_npis is None:
        return None
    if not probed_npis:
        return []
    npi_filter = "\n          AND a.npi = ANY(CAST(:_probe_matched_npis AS bigint[]))"
    probed_ev = combined_po_probed_evidence_prefilter(po_branch)
    if probed_ev is not None:
        from api.network_provider_only_npi import _strip_redundant_po_evidence_probe

        cleaned_po_extra = _strip_redundant_po_evidence_probe(po_a_extra, po_branch.po_spatial_scope)
        probed_po = replace(
            po_branch,
            extra_clause=cleaned_po_extra,
            ilike_clause="",
            po_bbox_prefilter=None,
            po_evidence_prefilter=probed_ev,
        )
    else:
        probed_po = replace(po_branch, extra_clause=po_a_extra + npi_filter, ilike_clause="")
    probed_nearby = replace(
        nearby,
        extra_clause=office_a_extra + npi_filter,
        ilike_clause="",
        combined_po_branch=probed_po,
    )
    probed_sql = build_native_nearby_sql(probed_nearby, cursor_clause=cursor_clause, **clean_options_by_name)
    return await connection.all(
        text(probed_sql),
        **batch_parameters_by_name,
        _probe_matched_npis=probed_npis,
    )


async def _try_name_probe_nearby_batch(
    connection,
    nearby: NearbySqlQuery,
    cursor_clause: str,
    batch_parameters_by_name: Mapping[str, object],
    clean_options_by_name: Mapping[str, Any],
    probe_cache_by_key: dict[tuple[str, int], list[int] | None] | None,
) -> Sequence[Any] | None:
    if nearby.has_multi_branches:
        if nearby.combined_po_branch is not None and not nearby.extra_geo_branches and not nearby.skip_primary_branch:
            return await _try_combined_po_name_probe_batch(
                connection, nearby, cursor_clause, batch_parameters_by_name, clean_options_by_name, probe_cache_by_key
            )
        return None
    if clean_options_by_name.get("use_search_page") and nearby.search_table_sql:
        if not cursor_clause:
            uncounted_rows = await fetch_unscoped_name_page(
                connection,
                nearby,
                batch_parameters_by_name,
                taxonomy_where=_taxonomy_filter_where(nearby, on_search=True),
                search_geo_predicates=_search_geo_predicates,
                hydrated_geo_cte=_hydrated_geo_cte,
                nearest_first_pages=nearest_first_pages,
            )
            if uncounted_rows is not None:
                return uncounted_rows
        return await _try_network_name_probe_batch(
            connection, nearby, cursor_clause, batch_parameters_by_name, clean_options_by_name, probe_cache_by_key
        )
    return await _try_fallback_name_probe_batch(
        connection, nearby, cursor_clause, batch_parameters_by_name, clean_options_by_name, probe_cache_by_key
    )


async def fetch_nearby_batch(
    connection,
    nearby: NearbySqlQuery,
    cursor_clause: str,
    parameters_by_name: Mapping[str, object],
    page_options_by_name: Mapping[str, Any],
    *,
    is_requested_continuation: bool,
) -> Sequence[Any]:
    """Read the native batch after the cursor, deduping only the disc that holds it when the cursor is central.

    A disc whose rows all repeat served identities is skipped: the read resumes just past its edge. Farther out,
    and for the first page, one read of the whole radius serves the batch.
    """
    batch_parameters_by_name = dict(parameters_by_name)
    probe_cache_by_key = page_options_by_name.get("_name_probe_cache")
    clean_options_by_name = (
        {key: val for key, val in page_options_by_name.items() if key != "_name_probe_cache"}
        if "_name_probe_cache" in page_options_by_name
        else page_options_by_name
    )
    if _can_use_bounded_combined_po(nearby):
        bounded_combined_rows = await _fetch_bounded_combined_po_batch(
            connection, nearby, cursor_clause, batch_parameters_by_name, clean_options_by_name
        )
        if bounded_combined_rows is not None:
            return bounded_combined_rows
    use_bounded_continuation = (
        is_requested_continuation
        and not nearby.has_multi_branches
        and not _has_po_retained_prefilter(nearby)
        and not (nearby.search_provider_facts and nearby.claims_scope is not None)
        and not (bool(nearby.ilike_clause) and (nearby.search_provider_facts or nearby.name_has_trigram))
    )
    if use_bounded_continuation:
        bounded_rows = await _fetch_bounded_continuation_batch(
            connection, nearby, cursor_clause, batch_parameters_by_name, clean_options_by_name
        )
        if bounded_rows is not None:
            return bounded_rows
    probed_rows = await _try_name_probe_nearby_batch(
        connection, nearby, cursor_clause, batch_parameters_by_name, clean_options_by_name, probe_cache_by_key
    )
    if probed_rows is not None:
        return probed_rows
    radius_sql = build_native_nearby_sql(nearby, cursor_clause=cursor_clause, **clean_options_by_name)
    return await connection.all(text(radius_sql), **batch_parameters_by_name)


def _deferred_nearby_count_sql(
    nearby: NearbySqlQuery,
    *,
    source_table_sql: str,
    predicates: str,
    provider_predicates: str,
    defer_primary: bool,
    plan_member_sql: str | None = None,
) -> str:
    """Count exact office identities with at most one provider and primary-taxonomy probe per NPI."""
    id_col = nearby_identity_column(nearby)
    primary_check = _primary_taxonomy_exists_sql(nearby, npi_expr="nearby_npis.npi") if defer_primary else ""
    plan_check = f"nearby_npis.npi IN ({plan_member_sql})\n   AND " if plan_member_sql is not None else ""
    provider_check = _provider_exists_sql("nearby_npis.npi", provider_predicates)
    plan = optimize_network_geo_scan(
        nearby,
        from_sql=f"{source_table_sql} AS a",
        where_sql=predicates,
        default_score_expr=None,
        need_order_score=False,
        isolate_ownership=True,
    )
    if plan.needs_candidate_isolation:
        return render_isolated_deferred_count_sql(
            plan=plan,
            id_col=id_col,
            plan_check=plan_check,
            provider_check=provider_check,
            primary_check=primary_check,
        )
    return f"""WITH nearby_npis AS MATERIALIZED (
    SELECT a.npi, COUNT(DISTINCT a.{id_col}) AS office_count
      FROM {plan.from_sql}
     WHERE {plan.where_sql}
     GROUP BY a.npi
)
SELECT COALESCE(sum(nearby_npis.office_count), 0)::bigint AS total_count
  FROM nearby_npis
 WHERE {plan_check}{provider_check}{primary_check};"""


def _live_geo_predicates(
    nearby: NearbySqlQuery,
    taxonomy_where: str,
    *,
    bbox_clause: str,
    extra_clause: str,
) -> str:
    return f"""ST_DWithin(
           Geography(ST_MakePoint((a.long)::double precision, (a.lat)::double precision)),
           {_GEO_CENTER},
           {_GEO_RADIUS})
   AND a.lat IS NOT NULL
   AND a.long IS NOT NULL
   AND a.address_key IS NOT NULL{taxonomy_where}
   {nearby.geo_precision_clause}
   {nearby.geo_type_clause}
   {bbox_clause}
   {extra_clause}"""


def _bounded_probe_nearby_count_sql(
    nearby: NearbySqlQuery,
    *,
    source_table_sql: str,
    predicates: str,
    provider_predicates: str,
    defer_primary: bool,
    cap: int,
    use_lateral: bool,
) -> str:
    """Count exact identities with a bounded mrf.npi probe before touching large geo tables."""
    id_col = nearby_identity_column(nearby)
    over_cap_sql = f"EXISTS (SELECT 1 FROM matched_npis OFFSET {cap} LIMIT 1)"
    primary_a = _primary_taxonomy_exists_sql(nearby, npi_expr="a.npi") if defer_primary else ""
    primary_u = _primary_taxonomy_exists_sql(nearby, npi_expr="u.npi") if defer_primary else ""
    if use_lateral:
        under_from = (
            "matched_npis AS named\n"
            "      CROSS JOIN LATERAL (\n"
            "          SELECT a.*\n"
            f"            FROM {source_table_sql} AS a\n"
            "           WHERE a.npi = named.npi\n"
            "          OFFSET 0\n"
            "      ) AS a"
        )
        under_guard = f"NOT {over_cap_sql}"
    else:
        under_from = f"{source_table_sql} AS a"
        under_guard = (
            f"EXISTS (SELECT 1 FROM matched_npis)\n"
            f"       AND NOT {over_cap_sql}\n"
            "       AND a.npi IN (SELECT npi FROM matched_npis)"
        )
    return f"""WITH matched_npis AS MATERIALIZED (
    SELECT d.npi FROM mrf.npi AS d WHERE TRUE{provider_predicates} LIMIT {cap + 1}
),
over_nearby_npis AS MATERIALIZED (
    SELECT a.npi, a.{id_col} AS _id_key
      FROM {source_table_sql} AS a
     WHERE {over_cap_sql}
       AND {predicates}
       AND a.npi IS NOT NULL
),
over_verified AS (
    SELECT u.npi
      FROM (SELECT DISTINCT npi FROM over_nearby_npis) AS u
     WHERE {_provider_exists_sql("u.npi", provider_predicates)}{primary_u}
)
SELECT (
    SELECT COUNT(DISTINCT (a.npi, a.{id_col}))
      FROM {under_from}
     WHERE {under_guard}
       AND {predicates}
       AND a.npi IS NOT NULL{primary_a}
) + (
    SELECT COUNT(DISTINCT (n.npi, n._id_key))
      FROM over_nearby_npis AS n
      JOIN over_verified AS v ON v.npi = n.npi
) AS total_count;"""


def _split_count_sql(
    nearby: NearbySqlQuery,
    *,
    source_table_sql: str,
    predicates: str,
    provider_predicates: str,
    defer_primary: bool,
    plan_member_sql: str | None,
    probe_cap: int | None,
    use_lateral: bool,
) -> str:
    if probe_cap is not None and plan_member_sql is None and nearby.ilike_clause and nearby.name_has_trigram:
        return _bounded_probe_nearby_count_sql(
            nearby,
            source_table_sql=source_table_sql,
            predicates=predicates,
            provider_predicates=provider_predicates,
            defer_primary=defer_primary,
            cap=probe_cap,
            use_lateral=use_lateral,
        )
    return _deferred_nearby_count_sql(
        nearby,
        source_table_sql=source_table_sql,
        predicates=predicates,
        provider_predicates=provider_predicates,
        defer_primary=defer_primary,
        plan_member_sql=plan_member_sql,
    )


def build_native_nearby_count_sql(
    nearby: NearbySqlQuery,
    *,
    bbox_clause: str = "",
    legacy_plan: tuple[str, Sequence[str]] | None = None,
) -> str:
    """Build the exact native nearby count query from normalized fragments."""

    if nearby.has_multi_branches:
        return (
            f"WITH {_combined_eligible_geo_cte(nearby, spatial_first=True)}\n"
            f"SELECT COUNT(*) AS total_count FROM {_NATIVE_GEO_RELATION};"
        )
    if _has_po_retained_prefilter(nearby):
        return (
            f"WITH {_po_branch_eligible_geo_cte(nearby, spatial_first=True)}\n"
            f"SELECT COUNT(*) AS total_count FROM {_NATIVE_GEO_RELATION};"
        )
    if nearby.search_table_sql:
        return _search_nearby_count_sql(nearby, bbox_clause)
    plan_member_sql, filters = legacy_plan or (None, ())
    extra_clause = nearby.extra_clause if plan_member_sql is None else nearby_extra_clauses(filters, None, 0)[0]
    split = _split_provider_filters(extra_clause, nearby.ilike_clause)
    if split is not None:
        a_extra, provider_predicates = split
        can_defer_primary = nearby.use_taxonomy_filter and nearby.primary_only
        taxonomy_where = _taxonomy_filter_where(nearby, defer_primary_exists=can_defer_primary)
        predicates = _live_geo_predicates(nearby, taxonomy_where, bbox_clause=bbox_clause, extra_clause=a_extra)
        is_unified = bool(re.fullmatch(r"[a-z_][a-z_0-9]*\.entity_address_unified", nearby.address_table_sql))
        return _split_count_sql(
            nearby,
            source_table_sql=nearby.address_table_sql,
            predicates=predicates,
            provider_predicates=provider_predicates,
            defer_primary=can_defer_primary,
            plan_member_sql=plan_member_sql,
            probe_cap=_MAX_FALLBACK_NAME_PROBE_NPIS if is_unified else None,
            use_lateral=True,
        )
    source_sql = _NATIVE_NEARBY_COUNT_SOURCE_TEMPLATE.format(
        taxonomy_where=_taxonomy_filter_where(nearby),
        geo_precision_clause=nearby.geo_precision_clause,
        geo_type_clause=nearby.geo_type_clause,
        bbox_clause=bbox_clause,
        extra_clause=extra_clause,
        ilike_clause=nearby.ilike_clause,
        address_table_sql=nearby.address_table_sql,
    )
    if plan_member_sql is None:
        return f"\nSELECT COUNT(DISTINCT (a.npi, a.address_key)) AS total_count{source_sql};\n"
    # Evaluate the spatial and office predicates before matching the plan's members.
    return f"""WITH local_rows AS MATERIALIZED (
    SELECT a.npi, a.address_key{source_sql}
)
SELECT COUNT(DISTINCT (npi, address_key)) AS total_count
  FROM local_rows
 WHERE npi IN ({plan_member_sql});"""


def _search_nearby_count_sql(nearby: NearbySqlQuery, bbox_clause: str) -> str:
    """Count exact projected office identities with at most one existence probe per NPI."""
    if not nearby.search_provider_facts and not nearby.has_inline_provider_facts:
        split_source = (
            nearby.extra_clause if nearby.ilike_clause and nearby.name_has_trigram else nearby.search_extra_clause
        )
        split = _split_provider_filters(split_source, nearby.ilike_clause)
        if split is not None:
            a_extra, provider_predicates = split
            can_defer_primary = (
                nearby.use_taxonomy_filter and nearby.primary_only and not nearby.search_has_primary_taxonomy_array
            )
            taxonomy_where = _taxonomy_filter_where(nearby, on_search=True, defer_primary_exists=can_defer_primary)
            a_nearby = replace(nearby, extra_clause=a_extra, ilike_clause="")
            predicates = _search_geo_predicates(a_nearby, taxonomy_where) + (
                "\n   " + bbox_clause if bbox_clause else ""
            )
            return _split_count_sql(
                nearby,
                source_table_sql=nearby.search_table_sql,
                predicates=predicates,
                provider_predicates=provider_predicates,
                defer_primary=can_defer_primary,
                plan_member_sql=nearby.plan_member_sql,
                probe_cap=_MAX_NETWORK_NAME_PROBE_NPIS,
                use_lateral=False,
            )
    taxonomy_where = _taxonomy_filter_where(nearby, on_search=True)
    if nearby.use_office_identity:
        total = nearby_projected_total_sql(nearby)
    else:
        total = PROJECTED_TOTAL_SQL if nearby.search_provider_facts else "COUNT(DISTINCT (a.npi, a.address_key))"
    unscoped = unscoped_name_scope(nearby)
    if unscoped is not None:
        return projected_unscoped_name_count_sql(
            nearby,
            unscoped,
            taxonomy_where=taxonomy_where,
            bbox_clause=bbox_clause,
            total_expr=total,
            search_geo_predicates=_search_geo_predicates,
        )
    # A plain IN lets the planner pick a nested loop: it underestimates the rows in the radius by orders of magnitude.
    if search_scope_cte(nearby)[0]:
        return projected_full_join_count_sql(
            nearby,
            taxonomy_where=taxonomy_where,
            bbox_clause=bbox_clause,
            total_expr=total,
            search_geo_predicates=_search_geo_predicates,
            search_npi_source=_search_npi_source,
        )
    predicates = _search_geo_predicates(nearby, taxonomy_where) + "\n   " + bbox_clause
    from_sql = f"{nearby.search_table_sql} AS a{_search_npi_source(nearby)[1]}"
    return render_optimized_network_count_sql(nearby, from_sql=from_sql, where_sql=predicates, total_expr=total)


GEO_ENTITY_TYPE_PREDICATE = "d.entity_type_code = :entity_type_code"
_ENTITY_TYPE_CLAUSE = re.compile(r"\s*AND\s+" + re.escape(GEO_ENTITY_TYPE_PREDICATE))
_LIVE_NPI_SOURCE = ("d.npi", "\n      JOIN mrf.npi AS d ON d.npi = a.npi")
_PROVIDER_COLUMN = re.compile(r"(?<![\w.])d\s*\.")
_ADDRESS_COLUMN = re.compile(r"(?<![\w.])a\s*\.")


def _append_predicate(clause: str) -> str:
    if not clause:
        return ""
    return clause if clause[0].isspace() else f" {clause}"


def _split_provider_filters(extra_clause: str, ilike_clause: str) -> tuple[str, str] | None:
    """Move provider-only predicates to a per-NPI EXISTS check when safe."""
    a_extra, count = _ENTITY_TYPE_CLAUSE.subn("", extra_clause)
    if _PROVIDER_COLUMN.search(a_extra) or _ADDRESS_COLUMN.search(ilike_clause):
        return None
    entity_check = f" AND {GEO_ENTITY_TYPE_PREDICATE}" if count else ""
    return a_extra, f"{entity_check}{_append_predicate(ilike_clause)}"


def _provider_exists_sql(npi_expr: str, provider_predicates: str) -> str:
    return f"EXISTS (SELECT 1 FROM mrf.npi AS d WHERE d.npi = {npi_expr}{provider_predicates})"


def _search_npi_source(nearby: NearbySqlQuery) -> tuple[str, str]:
    """Skip the provider join when the search rows already prove NPI existence and no provider column is used."""
    if nearby.has_inline_provider_facts:
        return "a.npi", ""
    return _LIVE_NPI_SOURCE


def _search_geo_predicates(nearby: NearbySqlQuery, taxonomy_where: str) -> str:
    return f"""ST_DWithin(
           a.geo,
           Geography(ST_MakePoint(CAST(:in_long AS double precision), CAST(:in_lat AS double precision))),
           :radius * 1609.34)
   AND a.lat IS NOT NULL
   AND a.long IS NOT NULL
   AND a.address_key IS NOT NULL{nearby.search_npi_exists_clause}{taxonomy_where}
   {nearby.search_geo_precision_clause}
   {nearby.geo_type_clause}
   {nearby.search_extra_clause}{nearby.ilike_clause}"""


def _native_search_page_source(
    nearby: NearbySqlQuery,
    taxonomy_where: str,
    scope: tuple[str, str, str, str, bool],
) -> tuple[str, str, str, str]:
    scope_cte, scope_name, local_extra, deferred_exists, _clears_ilike = scope
    split = (
        _split_provider_filters(nearby.search_extra_clause, nearby.ilike_clause)
        if not nearby.search_provider_facts and not nearby.has_inline_provider_facts
        else None
    )
    if scope_cte:
        scoped_nearby = replace(nearby, extra_clause=local_extra, plan_member_sql=None)
        npi_column, npi_join = _search_npi_source(scoped_nearby)
        cte_prefix, membership_sql = _plan_member_predicate_sql(nearby, scope_cte, scope_name)
        predicates = (
            _search_geo_predicates(scoped_nearby, taxonomy_where) + f"\n   AND {membership_sql}{deferred_exists}"
        )
        return cte_prefix, npi_column, npi_join, predicates
    if split is not None:
        a_extra, provider_predicates = split
        predicates = (
            _search_geo_predicates(replace(nearby, extra_clause=a_extra, ilike_clause=""), taxonomy_where)
            + f"\n   AND {_provider_exists_sql('a.npi', provider_predicates)}"
        )
        return "", "a.npi", "", predicates
    npi_column, npi_join = _search_npi_source(nearby)
    return "", npi_column, npi_join, _search_geo_predicates(nearby, taxonomy_where)


def _native_search_page(nearby: NearbySqlQuery) -> str:
    """Limit physical search rows before hydrating wide provider/address records."""
    taxonomy_where = _taxonomy_filter_where(nearby, on_search=True)
    unscoped = unscoped_name_scope(nearby)
    if unscoped is not None:
        builder = projected_unscoped_name_page_sql if nearby.include_total else projected_knn_name_page_sql
        return builder(
            nearby,
            unscoped,
            taxonomy_where=taxonomy_where,
            search_geo_predicates=_search_geo_predicates,
            hydrated_geo_cte=_hydrated_geo_cte,
        )
    scope = search_scope_cte(nearby)
    if scope[0] and (scope[4] or scope[1] == "claims_members"):
        return projected_full_join_page_sql(
            nearby,
            scope[:4],
            taxonomy_where=taxonomy_where,
            search_geo_predicates=_search_geo_predicates,
            hydrated_geo_cte=_hydrated_geo_cte,
            clears_ilike=scope[4],
            search_npi_source=_search_npi_source,
        )
    scope_prefix, npi_column, npi_join, predicates = _native_search_page_source(nearby, taxonomy_where, scope)
    id_col = nearby_identity_column(nearby)
    office_tie_order = nearby_office_member_tie_order(nearby, alias="a")
    office_page_cols = nearby_office_page_columns(nearby, alias="a")
    page_from, page_where, score_order = optimize_native_search_page_scan(
        nearby,
        from_sql=f"{nearby.search_table_sql} AS a{npi_join}",
        where_sql=predicates,
        default_score_expr=nearby_effective_score_expr_sql(nearby, alias="a"),
        fallback_order_sql=_nearby_effective_score_order_sql(nearby, alias="a"),
    )
    return f"""WITH {scope_prefix}page_geo AS MATERIALIZED (
    SELECT pg_rows.*,
           ROW_NUMBER() OVER () AS _geo_page_position
      FROM (
          SELECT {npi_column} AS npi_code, a.address_key, a.location_key AS _geo_address_location_key,
                 a.geo <-> {_GEO_CENTER} AS cursor_distance_meters{office_page_cols}
            FROM {page_from}
           WHERE {page_where}
           ORDER BY a.geo <-> {_GEO_CENTER},
                    a.npi, a.{id_col},
                    {office_tie_order}{score_order}CASE a.type WHEN 'primary' THEN 0 WHEN 'practice' THEN 1 WHEN 'site' THEN 2 WHEN 'secondary' THEN 3 ELSE 9 END,
                    a.location_key
           LIMIT :limit
      ) AS pg_rows
),
{_hydrated_geo_cte(None, nearby, include_position=True)}
SELECT hydrated_geo.*, taxonomy.*, nucc.display_name AS taxonomy_display
  FROM hydrated_geo
  LEFT JOIN mrf.npi_taxonomy AS taxonomy ON hydrated_geo.npi_code = taxonomy.npi
  LEFT JOIN mrf.nucc_taxonomy AS nucc ON nucc.code = taxonomy.healthcare_provider_taxonomy_code
 ORDER BY hydrated_geo._geo_page_position ASC, hydrated_geo.npi_code ASC, hydrated_geo.address_key ASC;"""


def _anchor_ctes(nearby: NearbySqlQuery | None = None) -> str:
    key_match = (
        f"(address_key = CAST(:{_CURSOR_ADDRESS_KEY_PARAMETER} AS uuid)"
        f" OR _geo_office_key = CAST(:{_CURSOR_ADDRESS_KEY_PARAMETER} AS uuid))"
        if nearby is not None and getattr(nearby, "use_office_identity", False)
        else f"address_key = CAST(:{_CURSOR_ADDRESS_KEY_PARAMETER} AS uuid)"
    )
    return (
        "cursor_anchor_rows AS MATERIALIZED (\n"
        "    SELECT *\n"
        "      FROM selected_geo\n"
        f"     WHERE npi_code::text = :{_CURSOR_NPI_PARAMETER}\n"
        f"       AND {key_match}\n"
        ")"
    )


def _page_statement(
    common_ctes: str,
    import_context: ProviderImportQuery,
    nearby: NearbySqlQuery,
    *,
    has_anchor: bool,
    include_total: bool = True,
    prefilter_plan: ImportPrefilterPlan | None = None,
):
    key_col = nearby_cursor_key_column(nearby.use_office_identity)
    order_clause = _order_clause(import_context, "selected_geo", key_column=key_col)
    page_order_clause = _order_clause(import_context, "page_rows", key_column=key_col)
    anchor_join = "\n      CROSS JOIN cursor_anchor" if has_anchor else ""
    keyset_clause = (
        _keyset_clause(import_context, "selected_geo", "cursor_anchor", key_column=key_col) if has_anchor else ""
    )
    anchor_count = ", (SELECT COUNT(*) FROM cursor_anchor_rows) AS _geo_anchor_count" if has_anchor else ""
    geo_totals_sql = (
        f"SELECT COUNT(*) AS _geo_total{anchor_count} FROM selected_geo"
        if include_total
        else f"SELECT NULL::bigint AS _geo_total{anchor_count}"
    )
    return _statement(
        f"""WITH {common_ctes},
geo_totals AS ({geo_totals_sql}),
page_geo AS MATERIALIZED (
    SELECT page_rows.*,
           ROW_NUMBER() OVER (ORDER BY {page_order_clause}) AS _geo_page_position
      FROM (
          SELECT selected_geo.*
            FROM selected_geo{anchor_join}{keyset_clause}
           ORDER BY {order_clause}
           LIMIT :{_PAGE_LIMIT_PARAMETER}
      ) AS page_rows
),
{_hydrated_geo_cte(import_context, nearby, use_office_public_distance=True)}
SELECT hydrated_geo.*, taxonomy.*, nucc.display_name AS taxonomy_display, geo_totals.*
  FROM geo_totals
  LEFT JOIN hydrated_geo ON TRUE
  LEFT JOIN mrf.npi_taxonomy AS taxonomy ON hydrated_geo.npi_code = taxonomy.npi
  LEFT JOIN mrf.nucc_taxonomy AS nucc
    ON nucc.code = taxonomy.healthcare_provider_taxonomy_code
 ORDER BY hydrated_geo._geo_page_position ASC,
          hydrated_geo.npi_code ASC,
          hydrated_geo.address_key ASC""",
        import_context,
        prefilter_plan=prefilter_plan,
    )


def _hydrated_address_lateral_sql(nearby: NearbySqlQuery, address_key_join: str) -> str:
    """Build the lateral address hydration join for single or multi-branch office/PO/custom geo pages."""
    if nearby.has_multi_branches:
        arms: list[tuple[int, NearbySqlQuery]] = []
        if not nearby.skip_primary_branch:
            arms.append((0, nearby))
        if nearby.combined_po_branch is not None:
            arms.append((1, nearby.combined_po_branch))
        for offset, extra_branch in enumerate(nearby.extra_geo_branches):
            arms.append((2 + offset, extra_branch))
        if not arms:
            return f"""      JOIN LATERAL (
          SELECT a.*
            FROM {nearby.address_table_sql} AS a
           WHERE FALSE
          OFFSET 0
      ) AS a ON TRUE"""
        from db.models import EntityAddressUnified
        from process.network_compact_layout import compact_identifier

        unified_cols = ", ".join(f"a.{compact_identifier(col.name)}" for col in EntityAddressUnified.__table__.columns)
        arm_sqls: list[str] = []
        for arm_id, arm_query in arms:
            arm_npi = "COALESCE(a.npi, a.inferred_npi)" if arm_query.address_has_inferred_npi else "a.npi"
            arm_sqls.append(
                f"""          SELECT {unified_cols}
            FROM {arm_query.address_table_sql} AS a
           WHERE page_geo._geo_arm = {arm_id}
             AND {arm_npi} = page_geo.npi_code{address_key_join}"""
            )
        joined_arms = "\n          UNION ALL\n".join(arm_sqls)
        return f"""      JOIN LATERAL (
          SELECT * FROM (
{joined_arms}
          ) AS _hydrated_arm
          ORDER BY _hydrated_arm."confidence_score" DESC NULLS LAST,
                   _hydrated_arm."canonical_network_ids" ASC,
                   _hydrated_arm."location_key" ASC
          LIMIT 1
      ) AS a ON TRUE"""
    return f"""      JOIN LATERAL (
          SELECT a.*
            FROM {nearby.address_table_sql} AS a
           WHERE a.npi = page_geo.npi_code{address_key_join}
          OFFSET 0
      ) AS a ON TRUE"""


def _hydrated_geo_cte(
    import_context: ProviderImportQuery | None,
    nearby: NearbySqlQuery,
    *,
    include_position: bool = True,
    use_office_public_distance: bool = False,
) -> str:
    """Hydrate winning page_geo rows with full address and provider fields."""
    address_key_join = "".join(
        f"\n       AND a.{column} = page_geo._geo_address_{column}"
        for column in _address_row_key_columns(nearby.address_table_sql)
    )
    import_columns = ""
    effective_terms = import_context.effective_order_terms if import_context is not None else ()
    if import_context is not None and effective_terms:
        entity_cols: list[str] = []
        if not import_context.has_secondary_order or import_context.prepared.normalized_order_terms:
            entity_cols.append("page_geo._custom_import_entity_value")
        if import_context.has_secondary_order:
            entity_cols.append("page_geo._custom_import_order_entity_value")
        import_columns = "".join(f",\n           {col}" for col in entity_cols) + "".join(
            f",\n           page_geo.sort_{ordinal}" for ordinal, _term in enumerate(effective_terms)
        )
    from api.provider_list_sql import _is_unified_address_table

    ownership_parts: list[str] = []
    if _is_unified_address_table(nearby.address_table_sql):
        if nearby.address_has_entity_type:
            ownership_parts.append("a.entity_type AS _address_entity_type")
        if nearby.address_has_inferred_npi:
            ownership_parts.append("(a.npi IS NULL AND a.inferred_npi IS NOT NULL) AS _is_inferred_npi")
    ownership_columns = "".join(f",\n           {expr}" for expr in ownership_parts)
    office_columns = nearby_hydrated_office_columns(nearby)
    position_column = ",\n           page_geo._geo_page_position" if include_position else ""
    address_lateral = _hydrated_address_lateral_sql(nearby, address_key_join)
    distance_expr = (
        "ROUND(CAST(page_geo._geo_public_distance_meters / 1609.34 AS NUMERIC), 2) AS distance"
        if nearby.use_office_identity and use_office_public_distance
        else (
            "ROUND(\n"
            "               CAST(\n"
            "                   ST_Distance(\n"
            "                       Geography(ST_MakePoint((a.long)::double precision, (a.lat)::double precision)),\n"
            "                       Geography(ST_MakePoint(CAST(:in_long AS double precision), CAST(:in_lat AS double precision)))\n"
            "                   ) / 1609.34 AS NUMERIC\n"
            "               ),\n"
            "               2\n"
            "           ) AS distance"
        )
    )
    return f"""hydrated_geo AS MATERIALIZED (
    SELECT page_geo.npi_code,
           {distance_expr},
           page_geo.cursor_distance_meters,
           a.*, d.*{ownership_columns}{office_columns}{import_columns}{position_column}
      FROM page_geo
{address_lateral}
      JOIN mrf.npi AS d ON d.npi = page_geo.npi_code
)"""


def _order_term_specs(import_context: ProviderImportQuery) -> list[tuple[str, str, bool]]:
    """Build ordered (expr_template, direction, nullable) specs shared by ORDER BY and keyset pagination."""
    effective_terms = import_context.effective_order_terms
    if not effective_terms:
        return []
    specs: list[tuple[str, str, bool]] = []
    if not import_context.has_secondary_order:
        if effective_terms[0].absent_default is None:
            specs.append(("({alias}._custom_import_entity_value IS NULL)", "asc", False))
        for ordinal, term in enumerate(effective_terms):
            if term.absent_default is False:
                specs.append((f"COALESCE({{alias}}.sort_{ordinal}, FALSE)", term.direction, False))
            else:
                specs.append((f"{{alias}}.sort_{ordinal}", term.direction, True))
        return specs
    emitted_sources: set[str] = set()
    for ordinal, term in enumerate(effective_terms):
        if term.absent_default is False:
            specs.append((f"COALESCE({{alias}}.sort_{ordinal}, FALSE)", term.direction, False))
            continue
        if term.source not in emitted_sources:
            entity_col = (
                "_custom_import_entity_value" if term.source == "primary" else "_custom_import_order_entity_value"
            )
            specs.append((f"({{alias}}.{entity_col} IS NULL)", "asc", False))
            emitted_sources.add(term.source)
        specs.append((f"{{alias}}.sort_{ordinal}", term.direction, True))
    return specs


def _order_clause(import_context: ProviderImportQuery, alias: str, *, key_column: str = "address_key") -> str:
    specs = _order_term_specs(import_context)
    terms = [
        f"{expr.format(alias=alias)} {direction.upper()}{' NULLS LAST' if nullable else ''}"
        for expr, direction, nullable in specs
    ]
    terms.extend(
        (
            f"{alias}.cursor_distance_meters ASC",
            f"{alias}.npi_code ASC",
            f"{alias}.{key_column} ASC",
        )
    )
    return ", ".join(terms)


def _keyset_order_components(
    import_context: ProviderImportQuery,
    candidate_alias: str,
    anchor_alias: str,
    key_column: str,
) -> list[tuple[str, str, str, bool]]:
    """Build ordered (candidate, anchor, direction, nullable) tuples for keyset pagination."""

    order_components = [
        (expr.format(alias=candidate_alias), expr.format(alias=anchor_alias), direction, nullable)
        for expr, direction, nullable in _order_term_specs(import_context)
    ]
    order_components.extend(
        (
            (f"{candidate_alias}.cursor_distance_meters", f"{anchor_alias}.cursor_distance_meters", "asc", False),
            (f"{candidate_alias}.npi_code", f"{anchor_alias}.npi_code", "asc", False),
            (f"{candidate_alias}.{key_column}", f"{anchor_alias}.{key_column}", "asc", False),
        )
    )
    return order_components


def _keyset_clause(
    import_context: ProviderImportQuery,
    candidate_alias: str,
    anchor_alias: str,
    *,
    key_column: str = "address_key",
) -> str:
    """Build the SQL keyset predicate matching _order_clause for cursor pagination."""

    order_components = _keyset_order_components(import_context, candidate_alias, anchor_alias, key_column)
    prefixes: list[str] = []
    later_clauses: list[str] = []
    for candidate, anchor, direction, nullable in order_components:
        later_clauses.append(
            "(" + " AND ".join([*prefixes, _after_value(candidate, anchor, direction, nullable)]) + ")"
        )
        prefixes.append(f"{candidate} IS NOT DISTINCT FROM {anchor}")
    return "\n     WHERE (" + " OR ".join(later_clauses) + ")"


def _after_value(candidate: str, anchor: str, direction: str, nullable: bool) -> str:
    operator = ">" if direction == "asc" else "<"
    if not nullable:
        return f"{candidate} {operator} {anchor}"
    return f"({anchor} IS NOT NULL AND ({candidate} IS NULL OR {candidate} {operator} {anchor}))"


def _normalized_cursor_anchor(anchor: tuple[str, str] | None) -> tuple[str, str] | None:
    if anchor is None:
        return None
    if (
        type(anchor) is not tuple
        or len(anchor) != 2
        or type(anchor[0]) is not str
        or type(anchor[1]) is not str
        or len(anchor[0]) != 10
        or not anchor[0].isascii()
        or not anchor[0].isdigit()
    ):
        raise ValueError("custom-import geo cursor anchor is invalid")
    try:
        address_key = str(UUID(anchor[1]))
    except ValueError as exc:
        raise ValueError("custom-import geo cursor anchor is invalid") from exc
    return anchor[0], address_key


def _add_parameter(parameters_by_name: dict[str, object], name: str, value: object) -> None:
    if name in parameters_by_name:
        raise ValueError("native and custom-import geo SQL parameters collide")
    parameters_by_name[name] = value


def _statement(
    sql: str,
    import_context: ProviderImportQuery,
    *,
    prefilter_plan: ImportPrefilterPlan | None = None,
):
    binds = import_context.all_typed_binds
    if prefilter_plan is not None:
        binds = binds + prefilter_plan.prefilter.typed_binds
    return text(sql).bindparams(*binds)


__all__ = (
    "EXACT_GEO_PRECISION_CLAUSE",
    "ImportedGeoQuery",
    "ImportedGeoStatements",
    "NearbySqlQuery",
    "build_imported_geo_statements",
    "build_native_nearby_count_sql",
    "build_native_nearby_sql",
    "build_nearby_page_edge_sql",
    "fetch_nearby_batch",
    "nearby_batch_identities",
    "nearby_extra_clauses",
    "nearby_row_tiebreaker",
)
