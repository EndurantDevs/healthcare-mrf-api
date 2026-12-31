# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Partial Provider Directory refresh overlay, affected-group, and live-copy SQL builders."""

from __future__ import annotations

from process import entity_address_batch as address_batches
from process import entity_address_candidate_preparation as candidate_preparation
from process import entity_address_partial_projection as partial_projection
from process import entity_address_preparation_admission as preparation_admission
from process import entity_address_source_sharding as source_sharding
from process.addresses.compat import unified_module, unified_override
from process.addresses.constants import BASE_ADDRESS_VERSION, PROVIDER_DIRECTORY_PARTIAL_SCOPE_INDEX
from process.addresses.normalization.sql_exprs import (
    npi_entity_name_expr,
    npi_entity_subtype_expr,
    source_keyable_predicate,
)
from process.addresses.pipeline.provider_directory_scope import (
    missing_provider_directory_fence_relations,
    provider_directory_current_overlay_ctes_sql,
    validate_provider_directory_fence,
)
from process.addresses.runtime import archived_identifier, sql_literal
from process.entity_address_candidate_preparation import _PROVIDER_DIRECTORY_PARTIAL_OVERLAY_SOURCE_TEMPLATE
from process.entity_address_replacement import address_copy_columns
from process.entity_address_search_index_sql import partial_scope_index_sql


def partial_overlay_npi_context_sql(
    db_schema: str,
    available: dict[str, bool],
) -> tuple[str, str, tuple[str, str, str, str]]:
    """Return optional NPI joins and array expressions for overlay projection."""
    npi_join = f"LEFT JOIN {db_schema}.npi AS n ON n.npi = overlay.npi" if available.get("npi", False) else ""
    if not available.get("npi_address", False):
        return npi_join, "", ("ARRAY[0]::int[]", "ARRAY[0]::int[]", "ARRAY[0]::int[]", "ARRAY[0]::int[]")
    return (
        npi_join,
        f"""
        LEFT JOIN LATERAL (
            SELECT
                pa.taxonomy_array,
                pa.plans_network_array,
                pa.procedures_array,
                pa.medications_array
              FROM {db_schema}.npi_address AS pa
             WHERE pa.npi = overlay.npi
               AND pa.type = 'primary'
             ORDER BY pa.checksum
             LIMIT 1
        ) AS pa ON TRUE
        """,
        (
            "COALESCE(pa.taxonomy_array, ARRAY[0]::int[])::int[]",
            "COALESCE(pa.plans_network_array, ARRAY[0]::int[])::int[]",
            "COALESCE(pa.procedures_array, ARRAY[0]::int[])::int[]",
            "COALESCE(pa.medications_array, ARRAY[0]::int[])::int[]",
        ),
    )


def partial_overlay_source_select(
    db_schema: str,
    available: dict[str, bool],
    *,
    source_ids: list[str] | tuple[str, ...] | None = None,
    run_id: str | None = None,
    affected_group_table: str | None = None,
) -> str:
    """Project only current, dataset-member Provider Directory overlay rows."""
    native_mod = unified_module()
    scoped = candidate_preparation.active_overlay_scope()
    if scoped is not None and not source_ids and not run_id and not affected_group_table:
        has_members = bool(available.get("provider_directory_address_overlay.member_record_ids", True))
        return candidate_preparation.scoped_full_overlay_source_sql(
            native_mod, db_schema, available, scoped, has_member_record_ids=has_members
        )
    cached = partial_projection.cached_overlay_source(
        native_mod,
        db_schema,
        available,
        source_ids=source_ids,
        run_id=run_id,
        affected_group_table=affected_group_table,
    )
    if cached is not None:
        return cached
    npi_join, primary_npi_address_join, array_expressions = partial_overlay_npi_context_sql(db_schema, available)
    entity_name = npi_entity_name_expr("n") if npi_join else "NULL::varchar"
    entity_subtype = npi_entity_subtype_expr("n") if npi_join else "NULL::varchar"
    address_predicate = source_keyable_predicate(
        first_line="overlay.first_line",
        city="overlay.city_name",
        state="COALESCE(overlay.state_name, overlay.state_code)",
        zip_code="overlay.postal_code",
        country="COALESCE(NULLIF(overlay.country_code, ''), 'US')",
    )
    overlay_ctes_fn = unified_override(
        "_provider_directory_current_overlay_ctes_sql",
        provider_directory_current_overlay_ctes_sql,
    )
    return _PROVIDER_DIRECTORY_PARTIAL_OVERLAY_SOURCE_TEMPLATE.format(
        current_overlay_ctes=overlay_ctes_fn(
            db_schema,
            source_ids=source_ids,
            run_id=run_id,
            affected_group_table=affected_group_table,
            has_member_record_ids=bool(available.get("provider_directory_address_overlay.member_record_ids", True)),
        ),
        entity_name=entity_name,
        entity_subtype=entity_subtype,
        taxonomy_array=array_expressions[0],
        plans_network_array=array_expressions[1],
        procedures_array=array_expressions[2],
        medications_array=array_expressions[3],
        base_address_version=BASE_ADDRESS_VERSION,
        overlay_updated_at=candidate_preparation.overlay_updated_at_sql(),
        npi_join=npi_join,
        primary_npi_address_join=primary_npi_address_join,
        address_predicate=address_predicate,
    )


def bounded_source_select_sql(source_select: str, row_limit: int | None) -> str:
    if not row_limit or row_limit <= 0:
        return source_select
    return f"(\nSELECT * FROM (\n{source_select.strip()}\n) AS src LIMIT {int(row_limit)}\n)"


def current_provider_directory_source_selects(
    db_schema: str,
    available: dict[str, bool],
    source_selects: list[str],
    *,
    source_ids: list[str] | tuple[str, ...] | None = None,
    run_id: str | None = None,
    test_limit_per_source: int | None = None,
    has_compatibility_data: bool = False,
    partial_refresh: bool = False,
) -> list[str]:
    """Replace compatibility Provider Directory selects with current overlay and typed selects."""
    validate_provider_directory_fence(
        available,
        has_compatibility_data=has_compatibility_data,
        partial_refresh=partial_refresh,
    )
    current_source_selects = [
        source_select
        for source_select in source_selects
        if not is_provider_directory_source_select(db_schema, source_select)
    ]
    if missing_provider_directory_fence_relations(available):
        return [candidate_preparation.source_sql(db_schema, sql) for sql in current_source_selects]
    overlay_select_fn = unified_override(
        "_provider_directory_partial_overlay_source_select",
        partial_overlay_source_select,
    )
    overlay_source_select = overlay_select_fn(
        db_schema,
        available,
        source_ids=source_ids,
        run_id=run_id,
    )
    current_source_selects.append(bounded_source_select_sql(overlay_source_select, test_limit_per_source))
    from process.provider_directory_cms_typed_offices import cms_typed_office_source

    typed_source = cms_typed_office_source(
        unified_module(),
        db_schema,
        available,
        source_ids=source_ids,
        run_id=run_id,
        partial_refresh=partial_refresh,
    )
    if typed_source is not None:
        current_source_selects.append(bounded_source_select_sql(typed_source, test_limit_per_source))
    return [candidate_preparation.source_sql(db_schema, sql) for sql in current_source_selects]


def evidence_group_match_sql(group_alias: str, row_alias: str) -> str:
    return address_batches.group_match_sql(unified_module(), group_alias, row_alias)


def entity_address_row_npi_expr(row_alias: str) -> str:
    return (
        f"COALESCE({row_alias}.npi, CASE\n"
        f"            WHEN {row_alias}.entity_type = 'npi' AND {row_alias}.entity_id ~ '^[0-9]+$'\n"
        f"                THEN {row_alias}.entity_id::bigint\n"
        f"            ELSE NULL::bigint\n"
        f"        END)"
    )


def partial_affected_group_table(stage_table: str) -> str:
    return archived_identifier(stage_table, "_pd_groups")


def affected_live_location_table(stage_table: str) -> str:
    return archived_identifier(stage_table, "_pd_live_locations")


def is_provider_directory_source_select(db_schema: str, source_select: str) -> bool:
    return (
        partial_projection.is_cached_source_sql(source_select)
        or f"FROM {db_schema}.provider_directory_practitioner_role AS role" in source_select
        or f"FROM {db_schema}.provider_directory_organization_affiliation AS affiliation" in source_select
        or f"FROM {db_schema}.provider_directory_organization AS organization" in source_select
        or f"FROM {db_schema}.{candidate_preparation.table_name('provider_directory_address_overlay')} AS overlay"
        in source_select
    )


def current_group_select_sql(source_select: str) -> str:
    return address_batches.current_group_select_sql(unified_module(), source_select)


def prepare_partial_affected_groups_sql(
    db_schema: str,
    group_table: str,
    source_selects: list[str],
    *,
    source_ids: list[str] | tuple[str, ...] | None = None,
) -> str:
    return address_batches.prepare_partial_groups_sql(
        unified_module(), db_schema, group_table, source_selects, source_ids=source_ids
    )


def index_affected_groups_sql(db_schema: str, group_table: str) -> str:
    """Build SQL indexing the partial affected-groups table."""
    index_name = archived_identifier(f"{group_table}_idx_group", "")
    return f"""
    CREATE INDEX {index_name}
        ON {db_schema}.{group_table} (
            entity_npi,
            entity_type,
            entity_id,
            address_key,
            street_key,
            city_key,
            state_key,
            zip_key,
            country_key
        );
    """


def index_partial_affected_groups_sql(db_schema: str, group_table: str) -> str:
    return index_affected_groups_sql(db_schema, group_table)


def partial_scope_index_preflight_sql(db_schema: str) -> str:
    scope_index = unified_override("PROVIDER_DIRECTORY_PARTIAL_SCOPE_INDEX", PROVIDER_DIRECTORY_PARTIAL_SCOPE_INDEX)
    sql_literal_fn = unified_override("_sql_literal", sql_literal)
    return partial_scope_index_sql(sql_literal_fn(db_schema), sql_literal_fn(scope_index))


async def preflight_partial_scope_index(db_schema: str) -> None:
    """Verify the Provider Directory overlay partial-scope index is valid before staging."""
    from db.models import db as default_db

    database = unified_override("db", default_db)
    scope_index = unified_override("PROVIDER_DIRECTORY_PARTIAL_SCOPE_INDEX", PROVIDER_DIRECTORY_PARTIAL_SCOPE_INDEX)
    preflight_sql_fn = unified_override("_partial_scope_index_preflight_sql", partial_scope_index_preflight_sql)
    index_is_valid = await preparation_admission.read_scalar(
        database, candidate_preparation.scope_index_sql(preflight_sql_fn(db_schema))
    )
    if index_is_valid:
        return
    raise RuntimeError(
        "entity-address-unified provider-directory-partial refresh requires valid index "
        f"{db_schema}.{scope_index}; publish "
        "provider_directory_address_overlay through Provider Directory artifact publication "
        "or repair the index online outside the import path before retrying."
    )


def affected_group_source_select_sql(db_schema: str, source_select: str, group_table: str) -> str:
    filtered_select = prefilter_npi_source_select_sql(db_schema, source_select, group_table)
    return f"""
    SELECT src.*
      FROM (
        {filtered_select.strip()}
      ) AS src
     WHERE EXISTS (
            SELECT 1
              FROM {db_schema}.{group_table} AS affected
             WHERE {evidence_group_match_sql("affected", "src")}
     )
    """


def affected_npi_source_select_sql(db_schema: str, source_select: str, group_table: str) -> str:
    """Restrict a non-Provider-Directory source select to affected NPIs."""
    prefiltered = prefilter_npi_source_select_sql(db_schema, source_select, group_table)
    if prefiltered != source_select and partial_projection.context_npi_relation(group_table) is not None:
        return prefiltered
    return f"""
    SELECT src.*
      FROM (
        {prefiltered.strip()}
      ) AS src
     WHERE src.npi IS NOT NULL
       AND EXISTS (
            SELECT 1
              FROM {db_schema}.{group_table} AS affected
             WHERE affected.entity_npi IS NOT NULL
               AND affected.entity_npi = src.npi
     )
    """


def prefilter_npi_source_select_sql(db_schema: str, source_select: str, group_table: str) -> str:
    """Inject an affected-NPI inner join into eligible source SELECT queries."""
    npi_relation = partial_projection.context_npi_relation(group_table)
    if npi_relation is not None:
        affected_join = (
            f"\n              JOIN {npi_relation} AS affected_npi\n                ON affected_npi.npi = {{alias}}.npi"
        )
    else:
        affected_join = f"""
              JOIN (
                    SELECT DISTINCT entity_npi
                      FROM {db_schema}.{group_table}
                     WHERE entity_npi IS NOT NULL
              ) AS affected_npi
                ON affected_npi.entity_npi = {{alias}}.npi"""
    doctors_table = candidate_preparation.table_name("doctor_clinician_address")
    markers = (
        (f"FROM {db_schema}.npi_address AS a", "a"),
        (f"FROM {db_schema}.{doctors_table} AS d", "d"),
        (f"FROM {db_schema}.doctor_clinician_address AS d", "d"),
        (f"FROM {db_schema}.cms_npd_address AS c", "c"),
        (f"FROM {db_schema}.mrf_address AS a", "a"),
        (f"FROM {db_schema}.provider_enrollment_ffs AS f", "f"),
    )
    for marker, alias in markers:
        if marker in source_select:
            return source_select.replace(
                marker,
                marker + affected_join.format(alias=alias),
                1,
            )
    return source_select


def partial_source_selects(
    db_schema: str,
    source_selects: list[str],
    *,
    affected_group_table: str,
) -> list[str]:
    """Scope non-Provider-Directory selects to affected NPIs for partial refreshes."""
    filtered_selects: list[str] = []
    provider_selects = 0
    for source_select in source_selects:
        if is_provider_directory_source_select(db_schema, source_select):
            filtered_selects.append(source_select)
            provider_selects += 1
        else:
            filtered_selects.append(affected_npi_source_select_sql(db_schema, source_select, affected_group_table))
    if not provider_selects:
        return []
    return filtered_selects


def partial_replacement_source_selects(
    db_schema: str,
    available: dict[str, bool],
    base_source_selects: list[str],
    *,
    affected_group_table: str,
    test_limit_per_source: int | None = None,
    has_compatibility_data: bool = False,
) -> list[str]:
    """Rebuild affected NPIs with every current Provider Directory source."""
    validate_provider_directory_fence(
        available,
        has_compatibility_data=has_compatibility_data,
        partial_refresh=True,
    )
    current_source_selects = [
        source_select
        for source_select in base_source_selects
        if not is_provider_directory_source_select(db_schema, source_select)
    ]
    overlay_select_fn = unified_override(
        "_provider_directory_partial_overlay_source_select",
        partial_overlay_source_select,
    )
    overlay_source_select = overlay_select_fn(
        db_schema,
        available,
        affected_group_table=affected_group_table,
    )
    current_source_selects.append(bounded_source_select_sql(overlay_source_select, test_limit_per_source))
    return partial_source_selects(
        db_schema,
        [candidate_preparation.source_sql(db_schema, sql) for sql in current_source_selects],
        affected_group_table=affected_group_table,
    )


def entity_address_column_list() -> str:
    return ", ".join(address_copy_columns())


def copy_unaffected_live_entity_rows_sql(
    db_schema: str,
    *,
    live_table: str,
    stage_table: str,
    affected_group_table: str,
    replacement_lookup_table: str | None = None,
    on_conflict: bool = True,
) -> str:
    """Build SQL copying unaffected live unified-address rows into the replacement stage."""
    columns = address_copy_columns()
    column_list = ", ".join(columns)
    select_list = ", ".join(f"live.{column}" for column in columns)
    resolved_lookup_table = replacement_lookup_table or stage_table
    on_conflict_sql = "ON CONFLICT (location_key) DO NOTHING" if on_conflict else ""
    live_npi_expr = entity_address_row_npi_expr("live")
    return f"""
    WITH affected_npis AS MATERIALIZED (
        SELECT DISTINCT affected.entity_npi
          FROM {db_schema}.{affected_group_table} AS affected
         WHERE affected.entity_npi IS NOT NULL
    ), affected_unknown_groups AS MATERIALIZED (
        SELECT affected.*
          FROM {db_schema}.{affected_group_table} AS affected
         WHERE affected.entity_npi IS NULL
    )
    INSERT INTO {db_schema}.{stage_table} ({column_list})
    SELECT {select_list}
      FROM {db_schema}.{live_table} AS live
      LEFT JOIN affected_npis AS affected_npi
        ON affected_npi.entity_npi = {live_npi_expr}
      LEFT JOIN {db_schema}.{resolved_lookup_table} AS replacement
        ON replacement.location_key = live.location_key
     WHERE affected_npi.entity_npi IS NULL
       AND NOT EXISTS (
            SELECT 1
              FROM affected_unknown_groups AS affected
             WHERE {evidence_group_match_sql("affected", "live")}
       )
       AND replacement.location_key IS NULL
    {on_conflict_sql};
    """


def prepare_affected_live_locations_sql(
    db_schema: str,
    *,
    live_table: str,
    affected_group_table: str,
    replacement_lookup_table: str,
    affected_location_table: str,
) -> str:
    """Materialize distinct live and staged location keys touched by a partial refresh."""
    return source_sharding.prepare_affected_live_locations_sql(
        unified_module(),
        db_schema,
        live_table=live_table,
        affected_group_table=affected_group_table,
        replacement_lookup_table=replacement_lookup_table,
        affected_location_table=affected_location_table,
    )


def index_affected_live_locations_sql(
    db_schema: str,
    affected_location_table: str,
) -> str:
    index_name = archived_identifier(f"{affected_location_table}_idx_location", "")
    return f"""
    CREATE UNIQUE INDEX {index_name}
        ON {db_schema}.{affected_location_table} (location_key);
    """
