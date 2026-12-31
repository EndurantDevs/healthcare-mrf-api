# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider Directory refresh scope, fence validation, and source-select builders."""

from __future__ import annotations

import importlib
from collections.abc import Sequence
from typing import Any

from db.models import db as default_db
from process import addresses as address_sql
from process import cms_npd_typed_address_source as cms_npd_source
from process import entity_address_candidate_preparation as candidate_preparation
from process import entity_address_preparation_admission as preparation_admission
from process import entity_address_source_sharding as source_sharding
from process import provider_directory_profile as profile_artifact
from process.addresses.compat import unified_logger, unified_module, unified_override
from process.addresses.constants import (
    BASE_ADDRESS_VERSION,
    DEFAULT_PROVIDER_DIRECTORY_PARTIAL_SCOPE,
    ENTITY_ADDRESS_REFRESH_MODE_FULL,
    ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL,
    ENTITY_ADDRESS_REFRESH_MODES,
    PROVIDER_DIRECTORY_COMPATIBILITY_ADDRESS_TABLES,
    PROVIDER_DIRECTORY_DATASET_FENCE_TABLES,
)
from process.addresses.normalization.sql_exprs import (
    coordinate_from_text_pair_sql,
    npi_entity_name_expr,
    npi_entity_subtype_expr,
    source_keyable_predicate,
)
from process.addresses.publish.schema_ops import has_table
from process.addresses.runtime import (
    clean_optional,
    coerce_str_list,
    hospital_facility_taxonomy_codes_sql,
    row_mapping,
    sql_literal,
    string_array_literal,
)

provider_directory_current_overlay_ctes_sql = candidate_preparation.current_overlay_ctes


def entity_address_refresh_mode(task: dict[str, Any]) -> str:
    """Resolve and validate the requested entity-address refresh mode."""
    raw = task.get("refresh_mode") or task.get("mode") or task.get("refresh_scope") or ""
    normalized_mode = str(raw).strip().lower().replace("_", "-")
    if not normalized_mode:
        return ENTITY_ADDRESS_REFRESH_MODE_FULL
    if normalized_mode in {"full", "rebuild", "full-rebuild"}:
        return ENTITY_ADDRESS_REFRESH_MODE_FULL
    if normalized_mode in {"ptg-partial", "partial-ptg", "ptg", "ptg-source", "ptg-source-refresh"}:
        unified_logger().warning(
            "entity-address-unified refresh_mode=%s is obsolete because PTG no longer "
            "publishes address rows; running a full unified-address refresh instead.",
            raw,
        )
        return ENTITY_ADDRESS_REFRESH_MODE_FULL
    if normalized_mode in {
        "provider-directory-partial",
        "partial-provider-directory",
        "provider-directory",
        "provider-directory-fhir",
        "fhir-provider-directory",
    }:
        return ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL
    raise ValueError(
        f"Unsupported entity-address-unified refresh_mode {raw!r}; "
        f"expected one of {sorted(ENTITY_ADDRESS_REFRESH_MODES)}"
    )


def provider_directory_source_ids(task: dict[str, Any]) -> list[str]:
    explicit = task.get("provider_directory_source_ids") or task.get("provider_directory_source_id")
    return coerce_str_list(explicit)


def provider_directory_run_id(task: dict[str, Any]) -> str | None:
    return clean_optional(task.get("provider_directory_run_id"))


def provider_directory_dataset_id(task: dict[str, Any]) -> str | None:
    return clean_optional(task.get("provider_directory_dataset_id"))


def provider_directory_dataset_fence_query(db_schema: str, named_editions: Sequence[Any] = ()) -> str:
    """Keep the ordinary publication query on its shared source-fence helper."""
    from process.provider_directory_generic_source_artifacts import current_dataset_fence_query

    return current_dataset_fence_query(db_schema, named_editions)


async def assert_current_provider_directory_dataset(
    db_schema: str,
    *,
    source_id: str,
    expected_dataset_id: str,
    expected_root_run_id: str,
) -> None:
    """Fail when the source no longer identifies one exact current dataset."""
    if candidate_preparation.current() is not None:
        return await candidate_preparation.assert_selected_dataset(
            db_schema, source_id, expected_dataset_id, expected_root_run_id
        )

    from process import provider_directory_published_source_replacement as replacement

    directory = importlib.import_module("process.provider_directory_fhir")
    if await replacement.is_address_selection_current(
        directory,
        db_schema,
        source_id,
        expected_dataset_id,
        expected_root_run_id,
    ):
        return

    database = unified_override("db", default_db)
    fence_query_fn = unified_override(
        "_provider_directory_current_dataset_fence_query",
        provider_directory_dataset_fence_query,
    )
    async with directory._artifact_selection_snapshot([source_id]) as named_editions:
        dataset_row = await preparation_admission.read_first(
            database,
            fence_query_fn(db_schema, named_editions),
            source_id=source_id,
            expected_dataset_id=expected_dataset_id,
            expected_root_run_id=expected_root_run_id,
        )
    if dataset_row is None or clean_optional(row_mapping(dataset_row).get("dataset_id")) != expected_dataset_id:
        raise RuntimeError("entity-address-unified Provider Directory dataset fence changed")
    provider_directory_fhir = importlib.import_module("process.provider_directory_fhir")
    try:
        await provider_directory_fhir.ensure_provider_directory_published_source_alias(
            source_id=source_id,
            expected_dataset_id=expected_dataset_id,
            expected_root_run_id=expected_root_run_id,
        )
    except RuntimeError as exc:
        raise RuntimeError("entity-address-unified Provider Directory dataset fence changed") from exc


def provider_directory_partial_scope(task: dict[str, Any]) -> str:
    default_scope = unified_override(
        "DEFAULT_PROVIDER_DIRECTORY_PARTIAL_SCOPE", DEFAULT_PROVIDER_DIRECTORY_PARTIAL_SCOPE
    )
    raw = task.get("provider_directory_partial_scope") or default_scope
    normalized_scope = str(raw).strip().lower().replace("_", "-")
    if normalized_scope in {"latest", "latest-run", "latest-complete", "latest-completed-run"}:
        return "latest-run"
    if normalized_scope in {"all", "full", "unscoped"}:
        return "all"
    raise ValueError(f"Unsupported provider_directory_partial_scope {raw!r}; expected latest-run or all")


def provider_directory_scope_filter_sql(
    alias: str,
    *,
    source_ids: list[str] | tuple[str, ...] | None = None,
    run_id: str | None = None,
    indent: str = "                   ",
) -> str:
    """Build SQL WHERE predicates scoping Provider Directory sources and runs."""
    clauses: list[str] = []
    if source_ids:
        clauses.append(f"{alias}.source_id = ANY({string_array_literal(list(source_ids))})")
    if run_id:
        sql_literal_fn = unified_override("_sql_literal", sql_literal)
        clauses.append(f"{alias}.last_seen_run_id = {sql_literal_fn(run_id)}")
    if not clauses:
        return ""
    return "".join(f"\n{indent}AND {clause}" for clause in clauses)


def provider_directory_live_source_filter_sql(
    db_schema: str,
    alias: str,
    *,
    source_ids: list[str] | tuple[str, ...] | None = None,
) -> str:
    """Filter live unified-address rows to selected Provider Directory endpoint siblings."""
    return source_sharding.live_source_filter_sql(unified_module(), db_schema, alias, source_ids=source_ids)


def missing_provider_directory_fence_relations(available: dict[str, bool]) -> list[str]:
    return [
        table_name for table_name in PROVIDER_DIRECTORY_DATASET_FENCE_TABLES if not available.get(table_name, False)
    ]


def validate_provider_directory_fence(
    available: dict[str, bool],
    *,
    has_compatibility_data: bool,
    partial_refresh: bool,
) -> None:
    missing_relations = missing_provider_directory_fence_relations(available)
    if not missing_relations or not (partial_refresh or has_compatibility_data):
        return
    raise RuntimeError(
        "entity-address-unified Provider Directory projection requires current "
        "dataset fence relations: " + ", ".join(missing_relations)
    )


async def has_provider_directory_compatibility_data(
    db_schema: str,
    available: dict[str, bool],
) -> bool:
    table_names = [
        table_name for table_name in PROVIDER_DIRECTORY_COMPATIBILITY_ADDRESS_TABLES if available.get(table_name, False)
    ]
    if not table_names:
        return False
    existence_checks = " OR ".join(
        f"EXISTS (SELECT 1 FROM {db_schema}.{table_name} LIMIT 1)" for table_name in table_names
    )
    database = unified_override("db", default_db)
    return bool(await preparation_admission.read_scalar(database, f"SELECT {existence_checks};"))


def latest_provider_directory_partial_scope_sql(db_schema: str, *, has_member_record_ids: bool = True) -> str:
    """Build SQL selecting the latest completed Provider Directory overlay run scope."""
    overlay_ctes_fn = unified_override(
        "_provider_directory_current_overlay_ctes_sql",
        provider_directory_current_overlay_ctes_sql,
    )
    return f"""
    {overlay_ctes_fn(db_schema, has_member_record_ids=has_member_record_ids)}
    SELECT
        dataset_run_id::varchar AS run_id,
        ARRAY_AGG(DISTINCT source_id ORDER BY source_id)::varchar[] AS source_ids,
        COUNT(*)::bigint AS source_count,
        MAX(dataset_published_at) AS latest_updated_at,
        ARRAY['current_overlay']::varchar[] AS scope_sources
      FROM current_overlay
  GROUP BY dataset_run_id
  ORDER BY MAX(dataset_published_at) DESC NULLS LAST, dataset_run_id DESC
     LIMIT 1;
    """


async def latest_provider_directory_partial_scope(db_schema: str) -> tuple[str | None, list[str], list[str]]:
    """Discover the latest completed Provider Directory overlay scope."""
    has_table_fn = unified_override("_has_table", has_table)
    if not await has_table_fn(db_schema, "provider_directory_source"):
        return None, [], []
    database = unified_override("db", default_db)
    scope_sql_fn = unified_override(
        "_latest_provider_directory_partial_scope_sql",
        latest_provider_directory_partial_scope_sql,
    )
    try:
        scope_row = await preparation_admission.read_first(database, scope_sql_fn(db_schema))
    except Exception as exc:
        from api.provider_directory_overlay_members import is_undefined_member_column_error

        if not is_undefined_member_column_error(exc):
            raise
        scope_row = await preparation_admission.read_first(
            database, scope_sql_fn(db_schema, has_member_record_ids=False)
        )
    if not scope_row:
        return None, [], []
    scope_fields = scope_row._mapping if hasattr(scope_row, "_mapping") else scope_row
    source_ids = coerce_str_list(scope_fields.get("source_ids"))
    scope_sources = coerce_str_list(scope_fields.get("scope_sources"))
    return clean_optional(scope_fields.get("run_id")), source_ids, scope_sources


def provider_directory_reference_resource_id_sql(reference: str, resource_type: str) -> str:
    return profile_artifact.fhir_reference_resource_id_sql(reference, resource_type)


def provider_directory_referenced_plans_sql(
    db_schema: str,
    owner_alias: str,
    has_insurance_plan: bool,
) -> str:
    """Build SQL selecting referenced Provider Directory InsurancePlan rows."""
    if not has_insurance_plan:
        return (
            "SELECT NULL::varchar AS resource_id, NULL::varchar AS plan_identifier, "
            "'[]'::jsonb AS network_refs WHERE FALSE"
        )
    plan_resource_id = provider_directory_reference_resource_id_sql(
        "plan_ref.value",
        "InsurancePlan",
    )
    return f"""
        SELECT DISTINCT
            insurance_plan.resource_id::varchar AS resource_id,
            NULLIF(BTRIM(insurance_plan.plan_identifier), '')::varchar AS plan_identifier,
            COALESCE(insurance_plan.network_refs::jsonb, '[]'::jsonb) AS network_refs
          FROM jsonb_array_elements_text(
                COALESCE({owner_alias}.insurance_plan_refs::jsonb, '[]'::jsonb)
          ) AS plan_ref(value)
          JOIN {db_schema}.provider_directory_insurance_plan AS insurance_plan
            ON insurance_plan.source_id = {owner_alias}.source_id
           AND insurance_plan.resource_id = {plan_resource_id}
    """


def provider_directory_resolved_networks_sql(
    db_schema: str,
    owner_alias: str,
    *,
    has_network_catalog: bool,
    has_organization: bool,
) -> str:
    """Build SQL resolving Provider Directory network names from catalog or organization."""
    network_resource_id = provider_directory_reference_resource_id_sql(
        "network_ref.reference",
        "Organization",
    )
    joins: list[str] = []
    name_candidates: list[str] = []
    if has_network_catalog:
        joins.append(
            f"LEFT JOIN {db_schema}.provider_directory_network_catalog AS network_catalog "
            f"ON network_catalog.source_id = {owner_alias}.source_id "
            f"AND network_catalog.network_resource_id = network_ref.network_resource_id"
        )
        name_candidates.append("network_catalog.provider_directory_network_name")
    if has_organization:
        joins.append(
            f"LEFT JOIN {db_schema}.provider_directory_organization AS network_organization "
            f"ON network_organization.source_id = {owner_alias}.source_id "
            f"AND network_organization.resource_id = network_ref.network_resource_id "
            "AND network_organization.active IS DISTINCT FROM false"
        )
        name_candidates.append("network_organization.name")
    if not name_candidates:
        return "SELECT NULL::varchar AS resource_id, NULL::varchar AS network_name WHERE FALSE"
    network_name = f"NULLIF(BTRIM(COALESCE({', '.join(name_candidates)})), '')"
    return f"""
        SELECT DISTINCT
            network_ref.network_resource_id::varchar AS resource_id,
            {network_name}::varchar AS network_name
          FROM (
                SELECT {network_resource_id}::varchar AS network_resource_id
                  FROM network_references AS network_ref
          ) AS network_ref
          {" ".join(joins)}
         WHERE network_ref.network_resource_id IS NOT NULL
           AND {network_name} IS NOT NULL
    """


def provider_directory_plan_network_join_sql(
    db_schema: str,
    owner_alias: str,
    available: dict[str, bool],
    *,
    include_insurance_plans: bool,
) -> str:
    """Build the lateral join resolving plan identifiers and network names."""
    referenced_plans_sql = provider_directory_referenced_plans_sql(
        db_schema,
        owner_alias,
        include_insurance_plans and available.get("provider_directory_insurance_plan", False),
    )
    resolved_networks_sql = provider_directory_resolved_networks_sql(
        db_schema,
        owner_alias,
        has_network_catalog=available.get("provider_directory_network_catalog", False),
        has_organization=available.get("provider_directory_organization", False),
    )
    return f"""
                  LEFT JOIN LATERAL (
                      WITH referenced_plans AS MATERIALIZED (
                          {referenced_plans_sql}
                      ), network_references AS (
                          SELECT network_ref.value::varchar AS reference
                            FROM jsonb_array_elements_text(
                                  COALESCE({owner_alias}.network_refs::jsonb, '[]'::jsonb)
                            ) AS network_ref(value)
                          UNION
                          SELECT plan_network_ref.value::varchar AS reference
                            FROM referenced_plans AS referenced_plan
                           CROSS JOIN LATERAL jsonb_array_elements_text(
                                  referenced_plan.network_refs
                           ) AS plan_network_ref(value)
                      ), resolved_networks AS (
                          {resolved_networks_sql}
                      )
                      SELECT
                          ARRAY(
                              SELECT DISTINCT plan_identifier
                                FROM referenced_plans
                               WHERE plan_identifier IS NOT NULL
                            ORDER BY plan_identifier
                          )::varchar[] AS plan_identifiers,
                          ARRAY(
                              SELECT network_name
                                FROM resolved_networks
                            ORDER BY network_name
                          )::varchar[] AS network_names
                  ) AS plan_network_evidence ON TRUE"""


def source_selects(
    db_schema: str,
    available: dict[str, bool],
    *,
    test_limit_per_source: int | None = None,
    provider_directory_source_ids: list[str] | tuple[str, ...] | None = None,
    provider_directory_run_id: str | None = None,
    is_address_canon_available: bool = True,
) -> list[str]:
    """Build normalized source queries for unified address materialization."""
    from process.addresses.pipeline.provider_directory_partial import bounded_source_select_sql

    select_context = address_sql.SourceSelectContext(
        db_schema=db_schema,
        available=available,
        base_address_version=BASE_ADDRESS_VERSION,
        semantic_now_sql=candidate_preparation.semantic_now_sql(),
        hospital_taxonomy_codes_sql=hospital_facility_taxonomy_codes_sql("                                "),
        is_address_canon_available=is_address_canon_available,
        npi_entity_name_expr=npi_entity_name_expr,
        npi_entity_subtype_expr=npi_entity_subtype_expr,
        address_keyable_predicate=source_keyable_predicate,
        coordinate_from_text_pair_sql=coordinate_from_text_pair_sql,
        provider_directory_scope_filter_sql=lambda alias: provider_directory_scope_filter_sql(
            alias,
            source_ids=provider_directory_source_ids,
            run_id=provider_directory_run_id,
        ),
        provider_directory_plan_network_join_sql=lambda alias, include_plans: provider_directory_plan_network_join_sql(
            db_schema,
            alias,
            available,
            include_insurance_plans=include_plans,
        ),
    )
    select_queries = address_sql.build_source_selects(select_context)
    select_queries += cms_npd_source.eau_source_selects(
        unified_module(), db_schema, available, is_address_canon_available=is_address_canon_available
    )
    return [bounded_source_select_sql(select_sql, test_limit_per_source) for select_sql in select_queries]
