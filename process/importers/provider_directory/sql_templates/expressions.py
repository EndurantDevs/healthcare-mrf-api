# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL identifier quoting, routing, FIPS/country restore, and contact SQL expressions."""

from __future__ import annotations

import hashlib
import os
from typing import Any

from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.sql.sqltypes import JSON as SQLAlchemyJSON

from process import provider_directory_generic_source_adapters as source_adapters
from process import provider_directory_profile as profile_artifact
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.sql_templates.schema_constants import US_STATE_FIPS_TO_ABBR

__all__ = (
    "POSTGRES_IDENTIFIER_MAX_LENGTH",
    "_bounded_identifier",
    "_canonical_contact_number_expr",
    "_contact_country_key_expr",
    "_contact_digits_expr",
    "_contact_extension_expr",
    "_contact_main_expr",
    "_contact_pair_sql_context",
    "_country_restore_default_us_sql",
    "_country_restore_sql",
    "_provider_directory_index_elements_sql",
    "_provider_directory_profile_target_coordinates",
    "_q",
    "_qt",
    "_schema",
    "_sql_ref_matches_resource",
    "_sql_reference_resource_id",
    "_sql_string_literal",
    "_state_fips_restore_sql",
    "_unscoped_qt",
)

POSTGRES_IDENTIFIER_MAX_LENGTH = 63


def _schema() -> str:
    return monolith_override("os", os).getenv("HLTHPRT_DB_SCHEMA") or "mrf"


def _q(identifier: str) -> str:
    return '"' + str(identifier).replace('"', '""') + '"'


def _unscoped_qt(schema: str, table: str) -> str:
    """Return a qualified live relation without artifact scope routing."""
    return f"{monolith_override('_q', _q)(schema)}.{monolith_override('_q', _q)(table)}"


def _qt(schema: str, table: str) -> str:
    from process.provider_directory_source_storage_binding import source_relation_coordinates

    scoped_table = monolith_attr("_PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES").get().get(table, table)
    if not isinstance(scoped_table, str):
        return monolith_override("source_adapters", source_adapters).named_artifact_input_relation(
            monolith_module(), table, scoped_table
        )
    return monolith_override("_unscoped_qt", _unscoped_qt)(*source_relation_coordinates(schema, table, scoped_table))


def _provider_directory_profile_target_coordinates(schema: str) -> dict[str, dict[str, str]]:
    """Resolve the existing logical Profile targets through normal source routing."""
    from process.provider_directory_source_storage_binding import source_relation_coordinates

    profile_mod = monolith_override("profile_artifact", profile_artifact)
    targets_by_role = {}
    overrides = monolith_attr("_PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES").get()
    for role, table in (
        ("evidence", profile_mod.PROFILE_EVIDENCE_TABLE),
        ("profile", profile_mod.PROFILE_TABLE),
    ):
        target_schema, name = source_relation_coordinates(schema, table, overrides.get(table, table))
        targets_by_role[role] = {"schema": target_schema, "name": name}
    return targets_by_role


def _provider_directory_index_elements_sql(model: Any, index: dict[str, Any]) -> str:
    elements: list[str] = []
    using = str(index.get("using") or "").strip().lower()
    table = getattr(model, "__table__", None)
    columns = getattr(table, "columns", {}) if table is not None else {}
    for raw_element in index.get("index_elements", ()) or ():
        element = str(raw_element)
        column = columns.get(element) if hasattr(columns, "get") else None
        column_type = getattr(column, "type", None)
        sqlalchemy_json_cls = monolith_override("SQLAlchemyJSON", SQLAlchemyJSON)
        jsonb_cls = monolith_override("JSONB", JSONB)
        if (
            using == "gin"
            and column is not None
            and isinstance(column_type, sqlalchemy_json_cls)
            and not isinstance(column_type, jsonb_cls)
        ):
            elements.append(f"({monolith_override('_q', _q)(element)}::jsonb)")
        else:
            elements.append(element)
    return ", ".join(elements)


def _bounded_identifier(name: str) -> str:
    """Return a deterministic PostgreSQL-safe identifier no longer than 63 bytes."""
    max_length = monolith_override("POSTGRES_IDENTIFIER_MAX_LENGTH", POSTGRES_IDENTIFIER_MAX_LENGTH)
    if len(name) <= max_length:
        return name
    digest = monolith_override("hashlib", hashlib).sha1(name.encode("utf-8", errors="ignore")).hexdigest()[:8]
    trim_to = max(1, max_length - len(digest) - 1)
    return f"{name[:trim_to]}_{digest}"


def _sql_string_literal(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _sql_ref_matches_resource(ref_expr: str, resource_type: str, resource_id_expr: str) -> str:
    reference_resource_id = monolith_override("_sql_reference_resource_id", _sql_reference_resource_id)
    return f"({reference_resource_id(ref_expr, resource_type)} = {resource_id_expr})"


def _sql_reference_resource_id(ref_expr: str, resource_type: str) -> str:
    return monolith_override("profile_artifact", profile_artifact).fhir_reference_resource_id_sql(
        ref_expr, resource_type
    )


def _state_fips_restore_sql(value_sql: str) -> str:
    fips_to_abbr = monolith_override("US_STATE_FIPS_TO_ABBR", US_STATE_FIPS_TO_ABBR)
    cases = "\n".join(f"                    WHEN '{fips}' THEN '{abbr}'" for fips, abbr in sorted(fips_to_abbr.items()))
    cleaned = f"NULLIF(BTRIM(({value_sql})::varchar), '')"
    return f"""
        CASE
            WHEN {cleaned} ~ '^[0-9]{{1,2}}$' THEN
                CASE LPAD({cleaned}, 2, '0')
{cases}
                    ELSE NULL
                END
            ELSE {value_sql}
        END
    """


def _country_restore_sql(value_sql: str) -> str:
    cleaned = f"NULLIF(BTRIM(({value_sql})::varchar), '')"
    token = f"UPPER(REGEXP_REPLACE(COALESCE(({value_sql})::varchar, ''), '[^A-Za-z0-9]+', '', 'g'))"
    return f"""
        CASE
            WHEN {cleaned} IS NULL THEN NULL::varchar
            WHEN {token} IN ('US', 'USA', 'UNITEDSTATES', 'UNITEDSTATESOFAMERICA', '840', '001') THEN 'US'
            ELSE UPPER({cleaned})
        END
    """


def _country_restore_default_us_sql(value_sql: str) -> str:
    country_restore = monolith_override("_country_restore_sql", _country_restore_sql)
    return f"COALESCE(NULLIF(({country_restore(value_sql)}), ''), 'US')"


def _contact_main_expr(expr: str) -> str:
    extension_pattern = "'[[:space:]]*(extension|ext\\.?|;ext=|#|x)[[:space:]]*[0-9]{1,16}[[:space:]]*$'"
    return f"regexp_replace(COALESCE({expr}, ''), {extension_pattern}, '', 'i')"


def _contact_digits_expr(expr: str) -> str:
    main_expr = monolith_override("_contact_main_expr", _contact_main_expr)(expr)
    return f"regexp_replace({main_expr}, '[^0-9]', '', 'g')"


def _contact_country_key_expr(expr: str) -> str:
    return f"regexp_replace(upper(COALESCE({expr}, '')), '[^A-Z]', '', 'g')"


def _canonical_contact_number_expr(expr: str, country_expr: str = "country_code") -> str:
    digits = monolith_override("_contact_digits_expr", _contact_digits_expr)(expr)
    country_key = monolith_override("_contact_country_key_expr", _contact_country_key_expr)(country_expr)
    default_us = f"({country_key} = '' OR {country_key} IN ('US', 'USA', 'UNITEDSTATES', 'UNITEDSTATESOFAMERICA'))"
    main = monolith_override("_contact_main_expr", _contact_main_expr)(expr)
    return (
        "CASE "
        f"WHEN {default_us} AND length({digits}) = 10 THEN {digits} "
        f"WHEN {default_us} AND length({digits}) = 11 AND left({digits}, 1) = '1' "
        f"THEN substring({digits} from 2) "
        f"WHEN BTRIM({main}) LIKE '+%' AND length({digits}) BETWEEN 8 AND 15 THEN {digits} "
        "ELSE NULL::varchar END"
    )


def _contact_pair_sql_context(
    context_prefix: str,
    telephone_expr: str,
    fax_expr: str,
    country_expr: str,
) -> dict[str, str]:
    """Build canonical phone and fax expressions for one SQL contact source."""
    return {
        f"{context_prefix}_phone_number_expr": monolith_override(
            "_canonical_contact_number_expr", _canonical_contact_number_expr
        )(
            telephone_expr,
            country_expr,
        ),
        f"{context_prefix}_fax_number_expr": monolith_override(
            "_canonical_contact_number_expr", _canonical_contact_number_expr
        )(
            fax_expr,
            country_expr,
        ),
    }


def _contact_extension_expr(expr: str) -> str:
    extension_pattern = "'(extension|ext\\.?|;ext=|#|x)[[:space:]]*[0-9]{1,16}[[:space:]]*$'"
    extract_pattern = "'^.*(extension|ext\\.?|;ext=|#|x)[[:space:]]*([0-9]{1,16})[[:space:]]*$'"
    return (
        "CASE "
        f"WHEN COALESCE({expr}, '') ~* {extension_pattern} "
        f"THEN NULLIF(regexp_replace(COALESCE({expr}, ''), {extract_pattern}, '\\2', 'i'), '')::varchar "
        "ELSE NULL::varchar END"
    )
