# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Corroboration table/view publication, location coordinate/address-key, and NPI backfills."""

from __future__ import annotations

from collections.abc import Mapping
from functools import partial
from typing import Any

from db.models import ProviderDirectoryLocation, db
from process import provider_directory_address_overlay_schema as overlay_schema
from process import provider_directory_profile_scope_copy as profile_scope_copy
from process.importers.provider_directory.artifact_sql import (
    _address_corroboration_index_name,
    provider_directory_address_corroboration_sql,
    provider_directory_location_coordinate_batch_sql,
)
from process.importers.provider_directory.artifacts.artifact_locks import (
    _prepare_provider_directory_artifact_stage,
    _provider_directory_artifact_build_guard,
    _provider_directory_artifact_relation_scope,
    _provider_directory_relation_attribute,
)
from process.importers.provider_directory.artifacts.bundle_cutover import (
    ProviderDirectoryArtifactBundle,
    _cutover_provider_directory_artifact_stage,
)
from process.importers.provider_directory.artifacts.bundle_orchestration import (
    _collect_provider_directory_artifact_stage,
)
from process.importers.provider_directory.compat import (
    monolith_attr,
    monolith_logger,
    monolith_module,
    monolith_override,
)
from process.importers.provider_directory.options import _clean_source_id_list
from process.importers.provider_directory.orchestration import (
    _ensure_provider_directory_network_catalog_populated,
    _is_address_corroboration_published,
    publish_provider_directory_network_catalog,
)
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildFence,
    ProviderDirectoryPreparedArtifactStage,
)
from process.provider_directory_identifier_policy import CMS_NPD_SOURCE_ID

__all__ = (
    "_address_corroboration_network_metrics",
    "_address_corroboration_publication_metrics",
    "_assert_no_resource_npi_candidates",
    "_assert_no_snapshot_npi_candidates",
    "_backfill_staged_location_coordinates",
    "_best_effort_drop_address_corroboration_stage",
    "_build_address_corroboration_stage",
    "_build_location_key_record",
    "_capture_address_corroboration_fence",
    "_create_provider_directory_address_corroboration_indexes",
    "_has_address_canon_functions",
    "_has_location_key_change",
    "_is_provider_directory_corroboration_artifact_published",
    "_is_table_present",
    "_location_canonical_fields",
    "_location_key_inputs",
    "_populate_address_corroboration_stage",
    "_prepared_address_corroboration_result",
    "_rename_address_corroboration_stage_indexes",
    "_sql_coalesce",
    "_swap_address_corroboration_stage",
    "backfill_provider_directory_location_coordinates",
    "backfill_provider_directory_resource_id_npis",
    "publish_provider_directory_address_corroboration_table",
    "publish_provider_directory_address_corroboration_view",
    "publish_provider_directory_location_address_keys",
)


def _override(default: Any) -> Any:
    return monolith_override(default.__name__, default)


async def publish_provider_directory_address_corroboration_view(db_schema: str | None = None) -> None:
    """Publish provider directory address corroboration view for provider-directory serving."""
    schema = db_schema or monolith_attr("_schema")()
    has_member_ids = await monolith_override("overlay_schema", overlay_schema).has_overlay_member_column(
        monolith_module(), schema
    )
    await monolith_override("db", db).status(
        _override(provider_directory_address_corroboration_sql)(schema, has_member_record_ids=has_member_ids)
    )


async def _create_provider_directory_address_corroboration_indexes(
    schema: str,
    table_name: str = "provider_directory_address_corroboration",
) -> None:
    table_ref = monolith_attr("_qt")(schema, table_name)
    index_name = _override(partial)(_override(_address_corroboration_index_name), table_name)
    statements = (
        f"""
        CREATE INDEX IF NOT EXISTS {monolith_attr("_q")(index_name("pd_price_addr_corrob_lookup_idx"))}
            ON {table_ref} (npi, address_key);
        """,
        f"""
        CREATE INDEX IF NOT EXISTS {monolith_attr("_q")(index_name("pd_price_addr_corrob_active_lookup_idx"))}
            ON {table_ref} (npi, address_key, provider_directory_observed_at DESC NULLS LAST)
            WHERE provider_directory_active_match IS TRUE;
        """,
        f"""
        CREATE INDEX IF NOT EXISTS {monolith_attr("_q")(index_name("pd_price_addr_corrob_source_snapshot_idx"))}
            ON {table_ref} (source_key, snapshot_id);
        """,
        f"""
        CREATE INDEX IF NOT EXISTS {monolith_attr("_q")(index_name("pd_price_addr_corrob_plan_pair_idx"))}
            ON {table_ref} (snapshot_id, plan_id, ptg_plan_id);
        """,
        f"""
        CREATE INDEX IF NOT EXISTS {monolith_attr("_q")(index_name("pd_price_addr_corrob_pd_source_idx"))}
            ON {table_ref} (provider_directory_source_id);
        """,
        f"""
        CREATE INDEX IF NOT EXISTS {monolith_attr("_q")(index_name("pd_price_addr_corrob_network_names_gin"))}
            ON {table_ref} USING gin (provider_directory_network_names);
        """,
    )
    for statement in statements:
        await monolith_override("db", db).status(statement)


async def _rename_address_corroboration_stage_indexes(schema: str, stage_table: str) -> None:
    for target_index_name in monolith_attr("PROVIDER_DIRECTORY_ADDRESS_CORROBORATION_INDEXES"):
        stage_index_name = _override(_address_corroboration_index_name)(stage_table, target_index_name)
        if stage_index_name == target_index_name:
            continue
        await monolith_override("db", db).status(
            f"ALTER INDEX IF EXISTS {monolith_attr('_qt')(schema, stage_index_name)} RENAME TO {monolith_attr('_q')(target_index_name)};"
        )


async def _swap_address_corroboration_stage(
    schema: str,
    stage_table: str,
    stage_ref: str,
    target_relation: str,
    build_fence: ProviderDirectoryArtifactBuildFence | None = None,
) -> None:
    del stage_ref
    await _override(_cutover_provider_directory_artifact_stage)(
        schema=schema,
        stage_table=stage_table,
        target_relation=target_relation,
        rename_stage_indexes=_override(_rename_address_corroboration_stage_indexes),
        build_fence=build_fence,
    )


async def _populate_address_corroboration_stage(
    schema: str,
    stage_ref: str,
    target_ref: str,
    select_sql: str,
    source_ids: list[str],
    *,
    target_kind: str | None = "",
) -> int:
    """Create a stage while retaining corroboration outside a source scope."""
    resolved_kind = (
        await _override(_provider_directory_relation_attribute)(
            schema, monolith_attr("PROVIDER_DIRECTORY_ADDRESS_CORROBORATION_VIEW"), "relkind"
        )
        if target_kind == ""
        else target_kind
    )
    if source_ids and resolved_kind is not None:
        await monolith_override("db", db).status(
            f"""
            CREATE UNLOGGED TABLE {stage_ref} AS
            SELECT *
              FROM {target_ref}
             WHERE NOT (
                 provider_directory_source_id = ANY(
                     CAST(:source_ids AS varchar[])
                 )
             );
            """,
            source_ids=source_ids,
        )
        copied_existing = int(await monolith_override("db", db).scalar(f"SELECT COUNT(*) FROM {stage_ref};") or 0)
        await monolith_override("db", db).status(f"INSERT INTO {stage_ref}\n{select_sql};", source_ids=source_ids)
        return copied_existing
    await monolith_override("db", db).status(f"CREATE UNLOGGED TABLE {stage_ref} AS\n{select_sql};")
    return 0


def _address_corroboration_publication_metrics(
    target_ref: str,
    row_count: int,
    network_catalog_metrics: dict[str, Any],
    source_ids: list[str],
    copied_existing: int,
) -> dict[str, Any]:
    metrics_by_field = {
        "published": True,
        "relation": target_ref,
        "rows": row_count,
        "storage": "table",
        "network_catalog": network_catalog_metrics,
    }
    if source_ids:
        metrics_by_field["copied_existing"], metrics_by_field["source_ids"] = copied_existing, source_ids
    return metrics_by_field


async def _address_corroboration_network_metrics(
    schema: str,
    source_ids: list[str],
    *,
    refresh_network_catalog: bool,
    metrics_override: dict[str, Any] | None,
) -> dict[str, Any]:
    """Return network metrics without rebuilding a prepared bundle stage."""
    if metrics_override is not None:
        return metrics_override
    if refresh_network_catalog:
        return await _override(publish_provider_directory_network_catalog)(
            schema, **({"source_ids": source_ids} if source_ids else {})
        )
    return await _override(_ensure_provider_directory_network_catalog_populated)(schema)


async def _prepared_address_corroboration_result(
    schema: str,
    stage_table: str,
    publish_metrics: dict[str, Any],
    build_fence: ProviderDirectoryArtifactBuildFence,
) -> tuple[dict[str, Any], ProviderDirectoryPreparedArtifactStage]:
    """Mark a corroboration stage logged and package it for bundle cutover."""
    from process import provider_directory_address_overlay_stage_ops as overlay_stage_ops

    await _override(_prepare_provider_directory_artifact_stage)(schema, stage_table)
    return (
        publish_metrics,
        _override(ProviderDirectoryPreparedArtifactStage)(
            schema=schema,
            stage_table=stage_table,
            target_relation=monolith_attr("PROVIDER_DIRECTORY_ADDRESS_CORROBORATION_VIEW"),
            rename_stage_indexes=_override(_rename_address_corroboration_stage_indexes),
            build_fence=build_fence,
            retired_overlay_relation=None
            if getattr(build_fence, "rollback_relation", None) is not None
            else overlay_stage_ops.sibling_overlay_stage_table_name(monolith_module(), stage_table),
        ),
    )


async def _best_effort_drop_address_corroboration_stage(stage_ref: str) -> None:
    """Clean a failed corroboration stage without masking its build error."""
    try:
        await monolith_override("db", db).status(f"DROP TABLE IF EXISTS {stage_ref};")
    except Exception:
        monolith_logger().warning("Failed to clean provider directory address stage table %s", stage_ref, exc_info=True)


async def _capture_address_corroboration_fence(
    schema: str, relation: str, source_ids: list[str], build_fence: ProviderDirectoryArtifactBuildFence
) -> ProviderDirectoryArtifactBuildFence:
    """Capture the selected logical overlay publication for corroboration."""
    from process.provider_directory_artifact_bundle_preparation import capture_address_corroboration_fence

    return await capture_address_corroboration_fence(monolith_module(), schema, relation, source_ids, build_fence)


async def _build_address_corroboration_stage(
    schema: str,
    stage_table: str,
    stage_ref: str,
    target_ref: str,
    select_sql: str,
    source_ids: list[str],
    network_catalog_metrics: dict[str, Any],
    *,
    target_kind: str | None = "",
) -> dict[str, Any]:
    """Populate and index a corroboration stage, returning publish metrics."""
    await monolith_override("db", db).status(f"DROP TABLE IF EXISTS {stage_ref};")
    copied_existing = await _override(_populate_address_corroboration_stage)(
        schema, stage_ref, target_ref, select_sql, source_ids, target_kind=target_kind
    )
    row_count = int(await monolith_override("db", db).scalar(f"SELECT COUNT(*) FROM {stage_ref};") or 0)
    await _override(_create_provider_directory_address_corroboration_indexes)(schema, stage_table)
    await monolith_override("db", db).status(f"ANALYZE {stage_ref};")
    return _override(_address_corroboration_publication_metrics)(
        target_ref, row_count, network_catalog_metrics, source_ids, copied_existing
    )


async def publish_provider_directory_address_corroboration_table(
    db_schema: str | None = None,
    *,
    refresh_network_catalog: bool = True,
    source_ids: list[str] | tuple[str, ...] | None = None,
    defer_cutover: bool = False,
    network_catalog_metrics_override: dict[str, Any] | None = None,
) -> Any:
    """Publish provider directory address corroboration table for provider-directory serving."""
    schema = db_schema or monolith_attr("_schema")()
    relation = monolith_attr("PROVIDER_DIRECTORY_ADDRESS_CORROBORATION_VIEW")
    effective_source_ids = _override(_clean_source_id_list)(source_ids)
    from process import provider_directory_address_overlay_cutover as overlay_cutover

    target_kind = await _override(_provider_directory_relation_attribute)(schema, relation, "relkind")
    overlay_cutover.ensure_corroboration_compatible_with_bundle(
        monolith_module(), effective_source_ids, target_kind=target_kind
    )
    network_catalog_metrics = await _override(_address_corroboration_network_metrics)(
        schema,
        effective_source_ids,
        refresh_network_catalog=refresh_network_catalog,
        metrics_override=network_catalog_metrics_override,
    )
    async with _override(_provider_directory_artifact_build_guard)(schema, relation) as build_fence:
        build_fence = await _override(_capture_address_corroboration_fence)(
            schema, relation, effective_source_ids, build_fence
        )
        stage_table = monolith_attr("_stage_table_name")()
        stage_ref, target_ref = monolith_attr("_qt")(schema, stage_table), monolith_attr("_qt")(schema, relation)
        target_kind, select_sql = await overlay_cutover.resolve_locked_corroboration_plan(
            monolith_module(), schema, relation, effective_source_ids
        )
        try:
            publish_result = await _override(_build_address_corroboration_stage)(
                schema,
                stage_table,
                stage_ref,
                target_ref,
                select_sql,
                effective_source_ids,
                network_catalog_metrics,
                target_kind=target_kind,
            )
            if defer_cutover:
                return await _override(_prepared_address_corroboration_result)(
                    schema, stage_table, publish_result, build_fence
                )
            await _override(_swap_address_corroboration_stage)(schema, stage_table, stage_ref, relation, build_fence)
            await monolith_override("db", db).status(f"ANALYZE {monolith_attr('_qt')(schema, relation)};")
            return publish_result
        except Exception:
            await _override(_best_effort_drop_address_corroboration_stage)(stage_ref)
            raise


async def backfill_provider_directory_location_coordinates(
    db_schema: str | None = None,
    *,
    run_id: str | None = None,
    source_ids: list[str] | tuple[str, ...] | None = None,
    seen_table: str | None = None,
    batch_size: int | None = None,
) -> int:
    """Repair stored Provider Directory coordinates that can be normalized safely."""

    from process.provider_directory_artifact_scratch_inputs import active_scratch_inputs

    if (
        active_scratch_inputs(monolith_module()) is not None
        or _override(ProviderDirectoryLocation).__tablename__
        not in monolith_attr("_PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES").get()
    ):
        from process.provider_directory_output_coordinate_backfill import backfill_location_coordinates

        return await backfill_location_coordinates(
            monolith_module(),
            db_schema,
            run_id=run_id,
            source_ids=source_ids,
            seen_table=seen_table,
        )
    return await _override(_backfill_staged_location_coordinates)(
        db_schema,
        run_id=run_id,
        source_ids=source_ids,
        seen_table=seen_table,
        batch_size=batch_size,
    )


async def _backfill_staged_location_coordinates(db_schema, *, run_id, source_ids, seen_table, batch_size):
    """Repair only the caller-owned staged Location relation in bounded transactions."""
    schema = db_schema or monolith_attr("_schema")()
    if not await _override(_is_table_present)(schema, "provider_directory_location"):
        return 0
    query_param_dict: dict[str, Any] = {}
    if run_id is not None:
        query_param_dict["run_id"] = run_id
    if source_ids:
        query_param_dict["source_ids"] = list(source_ids)
    total_updated = 0
    after_source_id: str | None = None
    after_resource_id: str | None = None
    bounded_batch_size = max(int(batch_size or monolith_attr("_location_coordinate_batch_size")()), 1)
    coordinate_batch_sql = _override(provider_directory_location_coordinate_batch_sql)(
        schema,
        run_id=run_id,
        source_ids=source_ids,
        seen_table=seen_table,
    )
    from process.provider_directory_cms_preparation import active_nonprofile_sql_transaction

    while True:
        async with active_nonprofile_sql_transaction(monolith_module()):
            coordinate_batch_result = await monolith_override("db", db).first(
                coordinate_batch_sql,
                **query_param_dict,
                after_source_id=after_source_id,
                after_resource_id=after_resource_id,
                batch_size=bounded_batch_size,
            )
        batch_result_mapping = (
            coordinate_batch_result._mapping
            if hasattr(coordinate_batch_result, "_mapping")
            else dict(coordinate_batch_result or {})
        )
        candidate_rows = int(batch_result_mapping.get("candidate_rows") or 0)
        updated_rows = int(batch_result_mapping.get("updated_rows") or 0)
        total_updated += updated_rows
        next_source_id = monolith_attr("_clean_text")(batch_result_mapping.get("last_source_id"))
        next_resource_id = monolith_attr("_clean_text")(batch_result_mapping.get("last_resource_id"))
        if candidate_rows <= 0 or not next_source_id or not next_resource_id:
            break
        if next_source_id == after_source_id and next_resource_id == after_resource_id:
            break
        after_source_id = next_source_id
        after_resource_id = next_resource_id
    return total_updated


async def _has_address_canon_functions(db_schema: str) -> bool:
    value = await monolith_override("db", db).scalar(
        "SELECT to_regprocedure(:signature);",
        signature=f"{db_schema}.addr_key_v1(text,text,text,text,text,text)",
    )
    return isinstance(value, str) and bool(value)


async def _is_table_present(db_schema: str, table_name: str) -> bool:
    return bool(
        await monolith_override("db", db).scalar(
            "SELECT to_regclass(:qualified_name) IS NOT NULL;",
            qualified_name=f"{db_schema}.{table_name}",
        )
    )


def _sql_coalesce(new_value: Any, old_value: Any) -> Any:
    """Return the Python equivalent of SQL COALESCE for one value."""

    return old_value if new_value is None else new_value


def _has_location_key_change(
    location_by_field: Mapping[str, Any],
    canonical_by_field: Mapping[str, Any],
    *,
    restored_city_name: str | None,
    restored_state_name: str | None,
    normalized_country: str | None,
) -> bool:
    """Match the SQL keyset updater's exact eligible-change predicate."""

    address_key = monolith_attr("_clean_text")(canonical_by_field.get("address_key"))
    if address_key is None:
        return False
    new_values = (
        ("old_address_key", address_key),
        ("old_zip5", _override(_sql_coalesce)(canonical_by_field.get("zip5"), location_by_field.get("old_zip5"))),
        ("old_city_name", _override(_sql_coalesce)(restored_city_name, location_by_field.get("old_city_name"))),
        ("old_state_name", _override(_sql_coalesce)(restored_state_name, location_by_field.get("old_state_name"))),
        (
            "old_state_code",
            _override(_sql_coalesce)(canonical_by_field.get("state_code"), location_by_field.get("old_state_code")),
        ),
        (
            "old_city_norm",
            _override(_sql_coalesce)(canonical_by_field.get("city_norm"), location_by_field.get("old_city_norm")),
        ),
        ("old_country_code", _override(_sql_coalesce)(normalized_country, location_by_field.get("old_country_code"))),
    )
    return any(location_by_field.get(old_field) != new_value for old_field, new_value in new_values)


def _location_canonical_fields(canonical_values: Any) -> dict[str, Any]:
    """Normalize one compact native result into named fields."""

    if isinstance(canonical_values, _override(Mapping)):
        return {field: canonical_values.get(field) for field in ("address_key", "state_code", "city_norm")}
    try:
        address_key, state_code, city_norm = canonical_values
    except (TypeError, ValueError) as exc:
        raise RuntimeError("provider_directory_location_address_native_row_invalid") from exc
    return {
        "address_key": address_key,
        "state_code": state_code,
        "city_norm": city_norm,
    }


def _build_location_key_record(
    location_row: Any,
    canonical_values: Any,
) -> tuple[tuple[Any, ...], bool]:
    """Build one native Location sidecar record."""

    row_by_field = location_row._mapping if hasattr(location_row, "_mapping") else dict(location_row)
    canonical_by_field = _override(_location_canonical_fields)(canonical_values)
    canonical_by_field["zip5"] = row_by_field.get("computed_zip5")
    address_key = canonical_by_field["address_key"]
    state_code = canonical_by_field["state_code"]
    city_norm = canonical_by_field["city_norm"]
    normalized_country = row_by_field.get("normalized_country")
    restored_city_name = row_by_field.get("restored_city_name")
    restored_state_name = (
        monolith_attr("_clean_text")(state_code) if row_by_field.get("restore_state_name") is True else None
    )
    has_change = _override(_has_location_key_change)(
        row_by_field,
        canonical_by_field,
        restored_city_name=restored_city_name,
        restored_state_name=restored_state_name,
        normalized_country=normalized_country,
    )
    return (
        str(row_by_field["source_id"]),
        str(row_by_field["resource_id"]),
        monolith_attr("_clean_text")(address_key),
        monolith_attr("_clean_text")(row_by_field.get("computed_zip5")),
        monolith_attr("_clean_text")(state_code),
        monolith_attr("_clean_text")(city_norm),
        restored_city_name,
        restored_state_name,
        normalized_country,
        has_change,
    ), has_change


def _location_key_inputs(location_rows: list[Any]) -> list[tuple[Any, ...]]:
    """Project SQL-resolved rows into the compact native input."""

    return [
        tuple(
            row_by_field.get(field)
            for field in (
                "first_line",
                "second_line",
                "resolved_city",
                "resolved_state",
                "postal_code",
                "effective_country",
            )
        )
        for location_row in location_rows
        for row_by_field in [location_row._mapping if hasattr(location_row, "_mapping") else dict(location_row)]
    ]


async def publish_provider_directory_location_address_keys(
    db_schema: str | None = None,
    *,
    run_id: str | None = None,
    source_ids: list[str] | tuple[str, ...] | None = None,
    seen_table: str | None = None,
    batch_size: int | None = None,
) -> int:
    """Publish address keys through bounded native snapshot preparation."""
    from process.provider_directory_output_address_key_backfill import publish_location_address_keys

    return await publish_location_address_keys(
        monolith_module(),
        db_schema,
        run_id=run_id,
        source_ids=source_ids,
        seen_table=seen_table,
        batch_size=batch_size,
    )


async def backfill_provider_directory_resource_id_npis(
    db_schema: str | None = None,
    *,
    run_id: str | None = None,
    source_ids: list[str] | tuple[str, ...] | None = None,
    seen_table: str | None = None,
) -> dict[str, int]:
    """Backfill payer rows that use the FHIR resource id as the NPI."""
    from process.provider_directory_output_npi_backfill import backfill_resource_id_npis

    return await backfill_resource_id_npis(
        monolith_module(),
        db_schema,
        run_id=run_id,
        source_ids=source_ids,
        seen_table=seen_table,
    )


async def _assert_no_resource_npi_candidates(
    schema: str,
    source_ids: list[str] | tuple[str, ...],
) -> None:
    """Refuse admitted publication if canonical NPI repair is still required."""

    cleaned_source_ids = [
        source_id
        for source_id in _override(_clean_source_id_list)(source_ids)
        if source_id != monolith_override("CMS_NPD_SOURCE_ID", CMS_NPD_SOURCE_ID)
    ]
    if not cleaned_source_ids:
        return
    async with monolith_override("profile_scope_copy", profile_scope_copy).prepared_read_transaction(monolith_module()):
        await _override(_assert_no_snapshot_npi_candidates)(schema, cleaned_source_ids)


async def _assert_no_snapshot_npi_candidates(schema, cleaned_source_ids):
    """Keep the original set-based refusal on the authenticated current scope."""
    for resource_type, table_name in (
        ("Practitioner", "provider_directory_practitioner"),
        ("Organization", "provider_directory_organization"),
    ):
        candidate_exists = bool(
            await monolith_override("db", db).scalar(
                f"""
                SELECT EXISTS (
                    SELECT 1
                      FROM {monolith_attr("_qt")(schema, table_name)} AS resource
                     WHERE resource.source_id = ANY(
                               CAST(:source_ids AS varchar[])
                           )
                       AND resource.npi IS NULL
                       AND resource.resource_id ~ '^[0-9]{{10}}$'
                     LIMIT 1
                );
                """,
                source_ids=cleaned_source_ids,
            )
        )
        if candidate_exists:
            raise RuntimeError(
                "provider_directory_profile_resource_id_npi_backfill_"
                "required_before_capacity_admission:" + resource_type
            )


async def _is_provider_directory_corroboration_artifact_published(
    *,
    source_ids: list[str] | tuple[str, ...] | None,
    network_catalog_metrics: dict[str, Any],
    artifact_bundle: ProviderDirectoryArtifactBundle | None,
) -> bool:
    """Build corroboration from either live artifacts or prepared bundle stages."""
    if artifact_bundle is None:
        return await _override(_is_address_corroboration_published)(
            refresh_network_catalog=False,
            source_ids=source_ids,
        )
    schema = monolith_attr("_schema")()
    if not await _override(_is_table_present)(schema, "entity_address_unified"):
        return False
    cleaned_source_ids = _override(_clean_source_id_list)(source_ids)
    with _override(_provider_directory_artifact_relation_scope)(artifact_bundle.relation_overrides):
        publish_result = await _override(publish_provider_directory_address_corroboration_table)(
            schema,
            refresh_network_catalog=False,
            source_ids=cleaned_source_ids,
            defer_cutover=True,
            network_catalog_metrics_override=network_catalog_metrics,
        )
    _override(_collect_provider_directory_artifact_stage)(
        publish_result,
        artifact_bundle,
    )
    return True
