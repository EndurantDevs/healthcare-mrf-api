# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL builders for Provider Directory address corroboration artifacts."""

from __future__ import annotations

from process import provider_directory_address_overlay_schema as overlay_schema
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.publication import PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE

__all__ = (
    "_address_corroboration_index_name",
    "_drop_address_corroboration_sql",
    "provider_directory_address_corroboration_select_sql",
    "provider_directory_address_corroboration_sql",
)


def provider_directory_address_corroboration_sql(
    db_schema: str | None = None,
    *,
    view_name: str = "provider_directory_address_corroboration",
    has_member_record_ids: bool = True,
    scoped_sources: bool = False,
) -> str:
    """Build a view that corroborates role-bound Provider Directory addresses.

    The compact address overlay is the driving relation, scoped to role and
    affiliation rows that can carry network context. Direct Organization
    address evidence stays in provider_directory_address_overlay for provider
    APIs, but is intentionally excluded from this PTG corroboration artifact.
    """

    schema = db_schema or monolith_attr("_schema")()
    view_ref = monolith_attr("_qt")(schema, view_name)
    plan_ref_resource_id_expr = monolith_attr("_sql_reference_resource_id")("plan_ref.value", "InsurancePlan")
    network_ref_resource_id_expr = monolith_attr("_sql_reference_resource_id")("network_ref.value", "Organization")
    source_filter_sql = " AND overlay.source_id = ANY(CAST(:source_ids AS varchar[]))" if scoped_sources else ""
    return monolith_attr("_render_provider_directory_sql")(
        "provider_directory_address_corroboration.sql",
        {
            "VIEW_REF": view_ref,
            "ADDRESS_OVERLAY_REF": monolith_attr("_qt")(
                schema,
                monolith_override("PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE", PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE),
            ),
            "OVERLAY_MEMBER_ARRAY_SQL": monolith_override(
                "overlay_schema", overlay_schema
            ).corroboration_member_array_sql(has_member_record_ids),
            "OVERLAY_SOURCE_FILTER_SQL": source_filter_sql,
            "PRACTITIONER_ROLE_REF": monolith_attr("_qt")(schema, "provider_directory_practitioner_role"),
            "PRACTITIONER_REF": monolith_attr("_qt")(schema, "provider_directory_practitioner"),
            "LOCATION_REF": monolith_attr("_qt")(schema, "provider_directory_location"),
            "INSURANCE_PLAN_REF": monolith_attr("_qt")(schema, "provider_directory_insurance_plan"),
            "PLAN_REF_RESOURCE_ID_SQL": plan_ref_resource_id_expr,
            "NETWORK_CATALOG_REF": monolith_attr("_qt")(
                schema, monolith_attr("PROVIDER_DIRECTORY_NETWORK_CATALOG_TABLE")
            ),
            "NETWORK_REF_RESOURCE_ID_SQL": network_ref_resource_id_expr,
            "SOURCE_REF": monolith_attr("_qt")(schema, "provider_directory_source"),
            "ORGANIZATION_AFFILIATION_REF": monolith_attr("_qt")(schema, "provider_directory_organization_affiliation"),
            "ORGANIZATION_REF": monolith_attr("_qt")(schema, "provider_directory_organization"),
        },
    )


def provider_directory_address_corroboration_select_sql(
    db_schema: str | None = None,
    *,
    has_member_record_ids: bool = True,
    scoped_sources: bool = False,
) -> str:
    """Build SQL for provider directory address corroboration select."""
    options_by_name: dict[str, bool] = {"has_member_record_ids": has_member_record_ids}
    if scoped_sources:
        options_by_name["scoped_sources"] = True
    return monolith_override("overlay_schema", overlay_schema).corroboration_select_sql(
        monolith_module(), db_schema, **options_by_name
    )


def _drop_address_corroboration_sql(schema: str, relation: str) -> str:
    relation_ref = monolith_attr("_qt")(schema, relation)
    return f"""
    DO $$
    DECLARE relkind_value "char";
    BEGIN
        SELECT cls.relkind
          INTO relkind_value
          FROM pg_class cls
          JOIN pg_namespace ns ON ns.oid = cls.relnamespace
         WHERE ns.nspname = {monolith_attr("_sql_string_literal")(schema)}
           AND cls.relname = {monolith_attr("_sql_string_literal")(relation)};

        IF relkind_value = 'v' THEN
            EXECUTE 'DROP VIEW {relation_ref}';
        ELSIF relkind_value = 'm' THEN
            EXECUTE 'DROP MATERIALIZED VIEW {relation_ref}';
        ELSIF relkind_value IN ('r', 'p') THEN
            EXECUTE 'DROP TABLE {relation_ref}';
        END IF;
    END $$;
    """


def _address_corroboration_index_name(table_name: str, target_index_name: str) -> str:
    if table_name == monolith_attr("PROVIDER_DIRECTORY_ADDRESS_CORROBORATION_VIEW"):
        return target_index_name
    return monolith_attr("_bounded_identifier")(f"{table_name}_{target_index_name}")
