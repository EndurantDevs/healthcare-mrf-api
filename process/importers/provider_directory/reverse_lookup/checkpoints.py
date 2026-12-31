# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Reverse-lookup and postal-partition checkpoint tracking and seen-row helpers."""

from __future__ import annotations

from typing import Any

from db.models import (
    ProviderDirectoryPractitionerRole,
    ProviderDirectoryReverseLookupCheckpoint,
    db,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.pagination import ScanPractitionerRoleFetchOptions
from process.importers.provider_directory.reverse_lookup.partitions import _uhc_role_postal_checkpoint_type

__all__ = (
    "_clear_reverse_lookup_checkpoints",
    "_mark_checkpointed_reverse_lookup_roles_seen",
    "_mark_postal_checkpointed_roles_seen",
    "_partition_checkpoint_owner_run_id",
    "_postal_checkpoint_seen_params",
    "_reverse_lookup_checkpoint_exclusion_sql",
    "_reverse_lookup_checkpoint_flush_rows",
    "_reverse_lookup_checkpoint_role_match_sql",
    "_reverse_lookup_checkpoint_row",
    "_reverse_lookup_checkpoint_source_ids",
)


def _reverse_lookup_checkpoint_flush_rows() -> int:
    return max(1, monolith_attr("DEFAULT_REVERSE_LOOKUP_CHECKPOINT_FLUSH_ROWS"))


def _partition_checkpoint_owner_run_id(
    source_record: dict[str, Any],
    run_id: str | None,
) -> str | None:
    clean_text = monolith_attr("_clean_text")
    return clean_text(source_record.get("_partition_checkpoint_owner_run_id")) or clean_text(run_id)


def _reverse_lookup_checkpoint_row(
    source: dict[str, Any],
    seed_resource_type: str,
    seed_resource_id: str,
    run_id: str | None,
) -> dict[str, Any]:
    canonical_api_base = monolith_attr("_canonical_base")(source.get("canonical_api_base") or source.get("api_base"))
    if not canonical_api_base:
        raise ValueError("reverse lookup checkpoint requires a canonical API base")
    now = monolith_attr("_now")()
    owner_run_id = monolith_override("_partition_checkpoint_owner_run_id", _partition_checkpoint_owner_run_id)(
        source,
        run_id,
    )
    return {
        "canonical_api_base": canonical_api_base,
        "seed_resource_type": seed_resource_type,
        "seed_resource_id": seed_resource_id,
        "last_completed_run_id": owner_run_id,
        "completed_at": now,
        "updated_at": now,
    }


def _reverse_lookup_checkpoint_exclusion_sql(
    options: ScanPractitionerRoleFetchOptions,
    resource_id_expr: str,
) -> str:
    """Exclude seeds already completed for the same canonical public endpoint."""
    canonical_api_base = monolith_attr("_canonical_base")(
        (options.source or {}).get("canonical_api_base") or (options.source or {}).get("api_base")
    )
    checkpoint_owner_run_id = monolith_override(
        "_partition_checkpoint_owner_run_id", _partition_checkpoint_owner_run_id
    )(
        options.source or {},
        options.run_id,
    )
    if not options.resume_completed_seeds or not canonical_api_base or not checkpoint_owner_run_id:
        return ""
    checkpoint_ref = monolith_attr("_qt")(
        monolith_attr("_schema")(), ProviderDirectoryReverseLookupCheckpoint.__tablename__
    )
    return f"""
                   AND NOT EXISTS (
                       SELECT 1
                         FROM {checkpoint_ref} AS checkpoint
                        WHERE checkpoint.canonical_api_base = :checkpoint_canonical_api_base
                          AND checkpoint.last_completed_run_id = :checkpoint_owner_run_id
                          AND checkpoint.seed_resource_type = :resource_type
                          AND checkpoint.seed_resource_id = {resource_id_expr}
                   )
            """


async def _clear_reverse_lookup_checkpoints(
    source_record: dict[str, Any],
    *,
    seed_resource_type: str | None = None,
    run_id: str | None = None,
) -> int:
    """Start the next completed scan fresh after every seed finished once."""
    canonical_api_base = monolith_attr("_canonical_base")(
        source_record.get("canonical_api_base") or source_record.get("api_base")
    )
    if not canonical_api_base:
        return 0
    seed_type_filter = "AND seed_resource_type = :seed_resource_type" if seed_resource_type else ""
    checkpoint_owner_run_id = monolith_override(
        "_partition_checkpoint_owner_run_id", _partition_checkpoint_owner_run_id
    )(
        source_record,
        run_id,
    )
    owner_filter = "AND last_completed_run_id = :checkpoint_owner_run_id" if checkpoint_owner_run_id else ""
    query_params_by_name = {"canonical_api_base": canonical_api_base}
    if seed_resource_type:
        query_params_by_name["seed_resource_type"] = seed_resource_type
    if checkpoint_owner_run_id:
        query_params_by_name["checkpoint_owner_run_id"] = checkpoint_owner_run_id
    checkpoint_ref = monolith_attr("_qt")(
        monolith_attr("_schema")(), ProviderDirectoryReverseLookupCheckpoint.__tablename__
    )
    deleted_count = await monolith_override("db", db).status(
        f"""
        DELETE FROM {checkpoint_ref}
         WHERE canonical_api_base = :canonical_api_base
           {seed_type_filter}
           {owner_filter};
        """,
        **query_params_by_name,
    )
    return int(deleted_count or 0)


def _reverse_lookup_checkpoint_source_ids(
    options: ScanPractitionerRoleFetchOptions,
) -> list[str]:
    return list(options.seed_source_ids or options.existing_seed_source_ids or ())


def _reverse_lookup_checkpoint_role_match_sql(
    role_alias: str,
    checkpoint_alias: str,
) -> str:
    ref_matches = monolith_attr("_sql_ref_matches_resource")
    practitioner_match = ref_matches(
        f"{role_alias}.practitioner_ref",
        "Practitioner",
        f"{checkpoint_alias}.seed_resource_id",
    )
    organization_match = ref_matches(
        f"{role_alias}.organization_ref",
        "Organization",
        f"{checkpoint_alias}.seed_resource_id",
    )
    location_match = ref_matches(
        "location_ref.value",
        "Location",
        f"{checkpoint_alias}.seed_resource_id",
    )
    return f"""
        (
            ({checkpoint_alias}.seed_resource_type = 'Practitioner' AND {practitioner_match})
         OR ({checkpoint_alias}.seed_resource_type = 'Organization' AND {organization_match})
         OR (
                {checkpoint_alias}.seed_resource_type = 'Location'
            AND EXISTS (
                SELECT 1
                  FROM jsonb_array_elements_text(
                           COALESCE({role_alias}.location_refs::jsonb, '[]'::jsonb)
                       ) AS location_ref(value)
                 WHERE {location_match}
            )
         )
        )
    """


def _reverse_lookup_seen_params(
    options: ScanPractitionerRoleFetchOptions,
) -> dict[str, Any] | None:
    source_ids = monolith_override("_reverse_lookup_checkpoint_source_ids", _reverse_lookup_checkpoint_source_ids)(
        options
    )
    canonical_api_base = monolith_attr("_canonical_base")(
        (options.source or {}).get("canonical_api_base") or (options.source or {}).get("api_base")
    )
    checkpoint_owner_run_id = monolith_override(
        "_partition_checkpoint_owner_run_id", _partition_checkpoint_owner_run_id
    )(options.source or {}, options.run_id)
    if not source_ids or not canonical_api_base or not checkpoint_owner_run_id:
        return None
    return {
        "run_id": options.run_id,
        "source_ids": source_ids,
        "canonical_api_base": canonical_api_base,
        "checkpoint_owner_run_id": checkpoint_owner_run_id,
    }


async def _mark_checkpointed_reverse_lookup_roles_seen(
    options: ScanPractitionerRoleFetchOptions,
) -> int:
    """Keep earlier reverse-lookup rows visible to stale cleanup during resumption."""
    if not options.resume_completed_seeds or not options.run_id:
        return 0
    query_params_by_name = _reverse_lookup_seen_params(options)
    if not query_params_by_name:
        return 0
    schema = monolith_attr("_schema")()
    qt = monolith_attr("_qt")
    role_ref = qt(schema, ProviderDirectoryPractitionerRole.__tablename__)
    checkpoint_ref = qt(schema, ProviderDirectoryReverseLookupCheckpoint.__tablename__)
    seen_ref = qt(schema, options.seen_table or monolith_attr("PROVIDER_DIRECTORY_IMPORT_SEEN_TABLE"))
    role_match_sql = monolith_override(
        "_reverse_lookup_checkpoint_role_match_sql", _reverse_lookup_checkpoint_role_match_sql
    )("role", "checkpoint")
    run_filter = "" if options.seen_table else "ON CONFLICT (run_id, resource_type, source_id, resource_id) DO NOTHING"
    database = monolith_override("db", db)
    await database.status(
        f"""
        UPDATE {role_ref} AS role
           SET last_seen_run_id = :run_id,
               updated_at = now()
          FROM {checkpoint_ref} AS checkpoint
         WHERE role.source_id = ANY(CAST(:source_ids AS varchar[]))
           AND checkpoint.canonical_api_base = :canonical_api_base
           AND checkpoint.last_completed_run_id = :checkpoint_owner_run_id
           AND {role_match_sql};
        """,
        **query_params_by_name,
    )
    return int(
        await database.status(
            f"""
            INSERT INTO {seen_ref} (run_id, resource_type, source_id, resource_id)
            SELECT DISTINCT :run_id, 'PractitionerRole', role.source_id, role.resource_id
              FROM {role_ref} AS role
              JOIN {checkpoint_ref} AS checkpoint
                ON checkpoint.canonical_api_base = :canonical_api_base
               AND checkpoint.last_completed_run_id = :checkpoint_owner_run_id
               AND {role_match_sql}
             WHERE role.source_id = ANY(CAST(:source_ids AS varchar[]))
            {run_filter};
            """,
            **query_params_by_name,
        )
        or 0
    )


def _postal_checkpoint_seen_params(
    source_record: dict[str, Any],
    source_ids: list[str],
    run_id: str | None,
) -> dict[str, Any] | None:
    canonical_api_base = monolith_attr("_canonical_base")(
        source_record.get("canonical_api_base") or source_record.get("api_base")
    )
    checkpoint_owner_run_id = monolith_override(
        "_partition_checkpoint_owner_run_id", _partition_checkpoint_owner_run_id
    )(
        source_record,
        run_id,
    )
    if not run_id or not source_ids or not canonical_api_base or not checkpoint_owner_run_id:
        return None
    return {
        "run_id": run_id,
        "source_ids": source_ids,
        "canonical_api_base": canonical_api_base,
        "checkpoint_owner_run_id": checkpoint_owner_run_id,
        "checkpoint_type": monolith_override("_uhc_role_postal_checkpoint_type", _uhc_role_postal_checkpoint_type)(
            source_record
        ),
    }


async def _mark_postal_checkpointed_roles_seen(
    source_record: dict[str, Any],
    source_ids: list[str],
    run_id: str | None,
    seen_table: str | None,
) -> int:
    """Preserve prior ZIP-partition rows during a resumed stale-cleanup run."""
    query_params_by_name = monolith_override("_postal_checkpoint_seen_params", _postal_checkpoint_seen_params)(
        source_record, source_ids, run_id
    )
    if query_params_by_name is None:
        return 0
    schema = monolith_attr("_schema")()
    qt = monolith_attr("_qt")
    role_ref = qt(schema, ProviderDirectoryPractitionerRole.__tablename__)
    checkpoint_ref = qt(schema, ProviderDirectoryReverseLookupCheckpoint.__tablename__)
    seen_ref = qt(schema, seen_table or monolith_attr("PROVIDER_DIRECTORY_IMPORT_SEEN_TABLE"))
    checkpoint_exists_sql = f"""
        EXISTS (
            SELECT 1
              FROM {checkpoint_ref} AS checkpoint
             WHERE checkpoint.canonical_api_base = :canonical_api_base
               AND checkpoint.last_completed_run_id = :checkpoint_owner_run_id
               AND checkpoint.seed_resource_type = :checkpoint_type
        )
    """
    run_conflict_sql = "" if seen_table else "ON CONFLICT (run_id, resource_type, source_id, resource_id) DO NOTHING"
    database = monolith_override("db", db)
    await database.status(
        f"""
        UPDATE {role_ref} AS role
           SET last_seen_run_id = :run_id,
               updated_at = now()
         WHERE role.source_id = ANY(CAST(:source_ids AS varchar[]))
           AND {checkpoint_exists_sql};
        """,
        **query_params_by_name,
    )
    return int(
        await database.status(
            f"""
            INSERT INTO {seen_ref} (run_id, resource_type, source_id, resource_id)
            SELECT :run_id, 'PractitionerRole', role.source_id, role.resource_id
              FROM {role_ref} AS role
             WHERE role.source_id = ANY(CAST(:source_ids AS varchar[]))
               AND {checkpoint_exists_sql}
            {run_conflict_sql};
            """,
            **query_params_by_name,
        )
        or 0
    )
