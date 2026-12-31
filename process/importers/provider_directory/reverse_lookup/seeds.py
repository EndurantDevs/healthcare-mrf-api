# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PractitionerRole reverse-lookup planning, stage/DB seed paging, and compact row helpers."""

from __future__ import annotations

from collections.abc import AsyncIterator, Iterator
from typing import Any

from db.models import db
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.pagination import ScanPractitionerRoleFetchOptions
from process.importers.provider_directory.reverse_lookup.checkpoints import (
    _partition_checkpoint_owner_run_id,
    _reverse_lookup_checkpoint_exclusion_sql,
)
from process.importers.provider_directory.reverse_lookup.partition_config import (
    _last_updated_partition_config,
    _source_resource_page_count,
)
from process.importers.provider_directory.reverse_lookup.partitions import _is_uhc_role_postal_partition_enabled

__all__ = (
    "_compact_linked_reference_rows",
    "_is_practitioner_role_reverse_lookup_planned",
    "_iter_scan_practitioner_role_seed_rows",
    "_minimal_resource_id_rows",
    "_needs_practitioner_role_reverse_lookup",
    "_practitioner_role_reverse_lookup_params",
    "_practitioner_role_reverse_lookup_resources",
    "_scan_practitioner_role_reverse_lookup_url",
    "_scan_practitioner_role_seed_rows",
    "_scan_role_db_seed_rows",
    "_scan_role_stage_seeds",
)


def _needs_practitioner_role_reverse_lookup(source: dict[str, Any], resource_type: str) -> bool:
    last_updated_config, _config_error = monolith_override(
        "_last_updated_partition_config", _last_updated_partition_config
    )(
        source,
        resource_type,
    )
    return (
        resource_type == "PractitionerRole"
        and last_updated_config is None
        and not monolith_override("_is_uhc_role_postal_partition_enabled", _is_uhc_role_postal_partition_enabled)(
            source
        )
        and bool(
            monolith_override(
                "_practitioner_role_reverse_lookup_resources", _practitioner_role_reverse_lookup_resources
            )(source)
        )
    )


def _is_practitioner_role_reverse_lookup_planned(source: dict[str, Any], resources: list[str]) -> bool:
    reverse_lookup_resources = monolith_override(
        "_practitioner_role_reverse_lookup_resources", _practitioner_role_reverse_lookup_resources
    )(source)
    return (
        monolith_override("_needs_practitioner_role_reverse_lookup", _needs_practitioner_role_reverse_lookup)(
            source, "PractitionerRole"
        )
        and "PractitionerRole" in resources
        and any(resource in resources for resource in reverse_lookup_resources)
    )


def _practitioner_role_reverse_lookup_resources(source: dict[str, Any] | None) -> tuple[str, ...]:
    source = source or {}
    api_base = monolith_attr("_canonical_base")(source.get("canonical_api_base") or source.get("api_base"))
    if api_base == monolith_attr("SCAN_PROVIDER_DIRECTORY_BASE"):
        return monolith_attr("SCAN_PRACTITIONER_ROLE_REVERSE_LOOKUP_RESOURCES")
    if api_base == monolith_attr("UHC_PROVIDER_DIRECTORY_BASE"):
        return monolith_attr("UHC_PRACTITIONER_ROLE_REVERSE_LOOKUP_RESOURCES")
    return ()


def _practitioner_role_reverse_lookup_params(source: dict[str, Any] | None) -> dict[str, str]:
    source = source or {}
    api_base = monolith_attr("_canonical_base")(source.get("canonical_api_base") or source.get("api_base"))
    if api_base == monolith_attr("SCAN_PROVIDER_DIRECTORY_BASE"):
        return monolith_attr("SCAN_PRACTITIONER_ROLE_REVERSE_LOOKUP_PARAMS")
    if api_base == monolith_attr("UHC_PROVIDER_DIRECTORY_BASE"):
        return monolith_attr("UHC_PRACTITIONER_ROLE_REVERSE_LOOKUP_PARAMS")
    return {}


def _scan_practitioner_role_seed_rows(
    source: dict[str, Any] | None, rows_by_resource: dict[str, list[dict[str, Any]]]
) -> Iterator[tuple[str, str, str]]:
    clean_text = monolith_attr("_clean_text")
    seen_resource_keys: set[tuple[str, str]] = set()
    search_params = monolith_override(
        "_practitioner_role_reverse_lookup_params", _practitioner_role_reverse_lookup_params
    )(source)
    for resource_type in monolith_override(
        "_practitioner_role_reverse_lookup_resources", _practitioner_role_reverse_lookup_resources
    )(source):
        search_param = search_params.get(resource_type)
        if not search_param:
            continue
        for row in rows_by_resource.get(resource_type, []):
            resource_id = clean_text(row.get("resource_id"))
            if not resource_id:
                continue
            key = (resource_type, resource_id)
            if key in seen_resource_keys:
                continue
            seen_resource_keys.add(key)
            yield (search_param, resource_type, resource_id)


async def _iter_scan_practitioner_role_seed_rows(
    rows_by_resource: dict[str, list[dict[str, Any]]],
    options: ScanPractitionerRoleFetchOptions,
) -> AsyncIterator[tuple[str, str, str]]:
    if options.seed_stage_table and options.seed_source_ids:
        stage_seeds_fn = monolith_override("_scan_role_stage_seeds", _scan_role_stage_seeds)
        async for seed in stage_seeds_fn(options):
            yield seed
        return
    in_memory_seed_count = 0
    memory_seeds_fn = monolith_override("_scan_practitioner_role_seed_rows", _scan_practitioner_role_seed_rows)
    for seed in memory_seeds_fn(options.source, rows_by_resource):
        in_memory_seed_count += 1
        yield seed
    if in_memory_seed_count:
        return
    if options.existing_seed_source_ids:
        db_seeds_fn = monolith_override("_scan_role_db_seed_rows", _scan_role_db_seed_rows)
        async for seed in db_seeds_fn(options):
            yield seed
        return


def _seed_checkpoint_query_context(options: ScanPractitionerRoleFetchOptions) -> tuple[str, str | None, str | None]:
    checkpoint_exclusion_sql = monolith_override(
        "_reverse_lookup_checkpoint_exclusion_sql", _reverse_lookup_checkpoint_exclusion_sql
    )(options, "seed.resource_id")
    checkpoint_canonical_api_base = monolith_attr("_canonical_base")(
        (options.source or {}).get("canonical_api_base") or (options.source or {}).get("api_base")
    )
    checkpoint_owner_run_id = monolith_override(
        "_partition_checkpoint_owner_run_id", _partition_checkpoint_owner_run_id
    )(options.source or {}, options.run_id)
    return checkpoint_exclusion_sql, checkpoint_canonical_api_base, checkpoint_owner_run_id


async def _scan_role_stage_seeds(
    options: ScanPractitionerRoleFetchOptions,
) -> AsyncIterator[tuple[str, str, str]]:
    """Page reverse lookup seed resource ids from the current import stage."""
    clean_text = monolith_attr("_clean_text")
    stage_ref = monolith_attr("_qt")(monolith_attr("_schema")(), options.seed_stage_table or "")
    source_ids = list(options.seed_source_ids or ())
    page_size = max(1, options.seed_page_size)
    search_params = monolith_override(
        "_practitioner_role_reverse_lookup_params", _practitioner_role_reverse_lookup_params
    )(options.source)
    checkpoint_exclusion_sql, checkpoint_canonical_api_base, checkpoint_owner_run_id = _seed_checkpoint_query_context(
        options
    )
    database = monolith_override("db", db)
    for resource_type in monolith_override(
        "_practitioner_role_reverse_lookup_resources", _practitioner_role_reverse_lookup_resources
    )(options.source):
        search_param = search_params.get(resource_type)
        if not search_param:
            continue
        last_resource_id = ""
        while True:
            resource_rows = await database.all(
                f"""
                SELECT DISTINCT seed.resource_id
                  FROM {stage_ref} AS seed
                 WHERE seed.resource_type = :resource_type
                   AND seed.source_id = ANY(CAST(:source_ids AS varchar[]))
                   AND seed.resource_id > :last_resource_id
                   {checkpoint_exclusion_sql}
                 ORDER BY seed.resource_id
                 LIMIT :limit;
                """,
                resource_type=resource_type,
                source_ids=source_ids,
                last_resource_id=last_resource_id,
                limit=page_size,
                checkpoint_canonical_api_base=checkpoint_canonical_api_base,
                checkpoint_owner_run_id=checkpoint_owner_run_id,
            )
            if not resource_rows:
                break
            for resource_row in resource_rows:
                resource_id = clean_text(resource_row[0])
                if not resource_id:
                    continue
                last_resource_id = resource_id
                yield (search_param, resource_type, resource_id)
            if len(resource_rows) < page_size:
                break


async def _scan_role_db_seed_rows(
    options: ScanPractitionerRoleFetchOptions,
) -> AsyncIterator[tuple[str, str, str]]:
    """Page reverse lookup seed resource ids from already imported source rows."""
    source_ids = list(options.existing_seed_source_ids or ())
    if not source_ids:
        return
    clean_text = monolith_attr("_clean_text")
    page_size = max(1, options.seed_page_size)
    search_params = monolith_override(
        "_practitioner_role_reverse_lookup_params", _practitioner_role_reverse_lookup_params
    )(options.source)
    checkpoint_exclusion_sql, checkpoint_canonical_api_base, checkpoint_owner_run_id = _seed_checkpoint_query_context(
        options
    )
    seed_table_by_resource_type = {
        "Practitioner": "provider_directory_practitioner",
        "Organization": "provider_directory_organization",
        "Location": "provider_directory_location",
    }
    schema = monolith_attr("_schema")()
    qt = monolith_attr("_qt")
    database = monolith_override("db", db)
    for resource_type in monolith_override(
        "_practitioner_role_reverse_lookup_resources", _practitioner_role_reverse_lookup_resources
    )(options.source):
        search_param = search_params.get(resource_type)
        table_name = seed_table_by_resource_type.get(resource_type)
        if not search_param or not table_name:
            continue
        last_resource_id = ""
        while True:
            resource_rows = await database.all(
                f"""
                SELECT DISTINCT seed.resource_id
                  FROM {qt(schema, table_name)} AS seed
                 WHERE seed.source_id = ANY(CAST(:source_ids AS varchar[]))
                   AND seed.resource_id > :last_resource_id
                   {checkpoint_exclusion_sql}
                 ORDER BY seed.resource_id
                 LIMIT :limit;
                """,
                resource_type=resource_type,
                source_ids=source_ids,
                last_resource_id=last_resource_id,
                limit=page_size,
                checkpoint_canonical_api_base=checkpoint_canonical_api_base,
                checkpoint_owner_run_id=checkpoint_owner_run_id,
            )
            if not resource_rows:
                break
            for resource_row in resource_rows:
                resource_id = clean_text(resource_row[0])
                if not resource_id:
                    continue
                last_resource_id = resource_id
                yield (search_param, resource_type, resource_id)
            if len(resource_rows) < page_size:
                break


def _scan_practitioner_role_reverse_lookup_url(
    source: dict[str, Any],
    search_param: str,
    resource_type: str,
    resource_id: str,
    *,
    page_count: int,
) -> str | None:
    api_base = monolith_attr("_canonical_base")(source.get("canonical_api_base") or source.get("api_base"))
    if not api_base:
        return None
    reference = f"{resource_type}/{resource_id}"
    resolved_count = monolith_override("_source_resource_page_count", _source_resource_page_count)(
        source, "PractitionerRole", page_count
    )
    return monolith_attr("_url_with_query_params")(
        f"{api_base}/PractitionerRole",
        {
            search_param: reference,
            "_count": str(resolved_count),
        },
    )


def _minimal_resource_id_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    clean_text = monolith_attr("_clean_text")
    return [{"resource_id": resource_id} for row in rows if (resource_id := clean_text(row.get("resource_id")))]


def _compact_linked_reference_rows(resource_type: str, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    clean_text = monolith_attr("_clean_text")
    reference_fields = tuple(
        field
        for fields_by_target in monolith_attr("LINKED_REFERENCE_FIELDS").get(resource_type, {}).values()
        for field in fields_by_target
    )
    compact_rows: list[dict[str, Any]] = []
    for row in rows:
        resource_id = clean_text(row.get("resource_id"))
        if not resource_id:
            continue
        compact_row_dict: dict[str, Any] = {"resource_id": resource_id}
        for field_name in reference_fields:
            value = row.get(field_name)
            if isinstance(value, list):
                compact_values = [clean_text(item) for item in value if clean_text(item)]
                if compact_values:
                    compact_row_dict[field_name] = compact_values
            elif cleaned := clean_text(value):
                compact_row_dict[field_name] = cleaned
        compact_rows.append(compact_row_dict)
    return compact_rows
