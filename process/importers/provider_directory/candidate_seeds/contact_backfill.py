# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory location contact and canonical resource SQL backfill helpers."""

from __future__ import annotations

import json
from typing import Any

from db.models import ProviderDirectoryCanonicalResource, ProviderDirectoryLocation, ProviderDirectorySourceResource, db
from process.importers.provider_directory.candidate_seeds.copy_upsert import _status_row_count
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.orchestration import _ensure_provider_directory_tables

__all__ = (
    "_canonical_backfill_resource_sql",
    "backfill_provider_directory_canonical_resources",
    "backfill_provider_directory_location_contacts",
    "provider_directory_location_contact_backfill_sql",
)


def provider_directory_location_contact_backfill_sql(schema: str) -> str:
    """Build SQL for provider directory location contact backfill."""
    table_ref = monolith_attr("_qt")(
        schema, monolith_override("ProviderDirectoryLocation", ProviderDirectoryLocation).__tablename__
    )
    phone_number = monolith_attr("_canonical_contact_number_expr")("loc.telephone_number", "loc.country_code")
    phone_extension = monolith_attr("_contact_extension_expr")("loc.telephone_number")
    fax_number_digits = monolith_attr("_canonical_contact_number_expr")("loc.fax_number", "loc.country_code")
    fax_extension = monolith_attr("_contact_extension_expr")("loc.fax_number")
    return f"""
        WITH computed AS (
            SELECT loc.source_id,
                   loc.resource_id,
                   {phone_number}::varchar AS phone_number,
                   {phone_extension}::varchar AS phone_extension,
                   {fax_number_digits}::varchar AS fax_number_digits,
                   {fax_extension}::varchar AS fax_extension
              FROM {table_ref} AS loc
             WHERE NULLIF(BTRIM(COALESCE(loc.telephone_number, '')), '') IS NOT NULL
                OR NULLIF(BTRIM(COALESCE(loc.fax_number, '')), '') IS NOT NULL
        )
        UPDATE {table_ref} AS target
           SET phone_number = computed.phone_number,
               phone_extension = computed.phone_extension,
               fax_number_digits = computed.fax_number_digits,
               fax_extension = computed.fax_extension,
               updated_at = now()
          FROM computed
         WHERE target.source_id = computed.source_id
           AND target.resource_id = computed.resource_id
           AND (
                target.phone_number IS DISTINCT FROM computed.phone_number
             OR target.phone_extension IS DISTINCT FROM computed.phone_extension
             OR target.fax_number_digits IS DISTINCT FROM computed.fax_number_digits
             OR target.fax_extension IS DISTINCT FROM computed.fax_extension
           );
    """


async def backfill_provider_directory_location_contacts(*, run_id: str | None = None) -> dict[str, Any]:
    """Backfill provider directory location contacts for existing provider-directory rows."""
    from process.provider_directory_artifact_scratch_inputs import active_scratch_inputs
    from process.provider_directory_cms_preparation import active_nonprofile_sql_transaction

    if (
        active_scratch_inputs(monolith_module()) is not None
        or monolith_override("ProviderDirectoryLocation", ProviderDirectoryLocation).__tablename__
        not in monolith_attr("_PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES").get()
    ):
        from process.provider_directory_output_contact_backfill import backfill_location_contacts

        summary_by_name = await backfill_location_contacts(monolith_module(), run_id=run_id)
    else:
        async with active_nonprofile_sql_transaction(monolith_module()):
            await monolith_override("_ensure_provider_directory_tables", _ensure_provider_directory_tables)()
            updated = monolith_override("_status_row_count", _status_row_count)(
                await monolith_override("db", db).status(
                    monolith_override(
                        "provider_directory_location_contact_backfill_sql",
                        provider_directory_location_contact_backfill_sql,
                    )(monolith_attr("_schema")())
                )
            )
        summary_by_name = {"location_contact_rows_updated": updated}
    print(
        "PROVIDER_DIRECTORY_CONTACT_BACKFILL_DONE\t"
        + monolith_override("json", json).dumps(summary_by_name, sort_keys=True, default=str)
    )
    return summary_by_name


def _canonical_backfill_resource_sql(resource_type: str, table_name: str) -> tuple[str, str]:
    """Build SQL for canonical backfill resource."""
    schema = monolith_attr("_schema")()
    source_ref = monolith_attr("_qt")(schema, "provider_directory_source")
    resource_ref = monolith_attr("_qt")(schema, table_name)
    canonical_ref = monolith_attr("_qt")(
        schema,
        monolith_override("ProviderDirectoryCanonicalResource", ProviderDirectoryCanonicalResource).__tablename__,
    )
    edge_ref = monolith_attr("_qt")(
        schema, monolith_override("ProviderDirectorySourceResource", ProviderDirectorySourceResource).__tablename__
    )
    canonical_target = monolith_attr("_q")(
        monolith_override("ProviderDirectoryCanonicalResource", ProviderDirectoryCanonicalResource).__tablename__
    )
    resource_type_literal = monolith_attr("_sql_string_literal")(resource_type)
    payload_sql = "(to_jsonb(r) - 'source_id' - 'last_seen_run_id' - 'observed_at' - 'updated_at')"
    base_sql = "COALESCE(NULLIF(src.canonical_api_base, ''), NULLIF(src.api_base, ''))"
    rows_where = (
        f"{base_sql} IS NOT NULL AND NULLIF(r.source_id, '') IS NOT NULL AND NULLIF(r.resource_id, '') IS NOT NULL"
    )
    canonical_sql = monolith_attr("_render_provider_directory_sql")(
        "provider_directory_canonical_resource_backfill.sql",
        {
            "CANONICAL_REF": canonical_ref,
            "BASE_SQL": base_sql,
            "RESOURCE_TYPE_SQL": resource_type_literal,
            "PAYLOAD_SQL": payload_sql,
            "RESOURCE_REF": resource_ref,
            "SOURCE_REF": source_ref,
            "ROWS_WHERE_SQL": rows_where,
            "CANONICAL_TARGET": canonical_target,
        },
    )
    edge_sql = monolith_attr("_render_provider_directory_sql")(
        "provider_directory_source_resource_backfill.sql",
        {
            "EDGE_REF": edge_ref,
            "BASE_SQL": base_sql,
            "RESOURCE_TYPE_SQL": resource_type_literal,
            "RESOURCE_REF": resource_ref,
            "SOURCE_REF": source_ref,
            "ROWS_WHERE_SQL": rows_where,
        },
    )
    return canonical_sql, edge_sql


async def backfill_provider_directory_canonical_resources(
    *,
    resources: Any = None,
) -> dict[str, Any]:
    """Backfill both canonical snapshots through one bounded native publication."""
    from process.provider_directory_output_canonical_backfill import backfill_canonical_resources

    summary_by_name = await backfill_canonical_resources(monolith_module(), resources=resources)
    print(
        "PROVIDER_DIRECTORY_CANONICAL_BACKFILL_DONE\t"
        + monolith_override("json", json).dumps(summary_by_name, sort_keys=True, default=str)
    )
    return summary_by_name
