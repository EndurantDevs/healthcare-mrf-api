# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Pure SQL expression and column builders for Provider Directory publication artifacts."""

from __future__ import annotations

import hashlib
import re
from typing import Any

from process.importers.provider_directory.compat import monolith_override

__all__ = (
    "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_INDEX_SUFFIXES",
    "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_IDENTIFIER_HEX_LENGTH",
    "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_LEGACY_IDENTIFIER_HEX_LENGTH",
    "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_NONCE_HEX_LENGTH",
    "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_OWNER_TOKEN_LENGTH",
    "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_PREFIX",
    "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE",
    "_address_overlay_stage_owner_token",
    "_coerce_rowcount",
    "_coordinate_country_key_sql",
    "_coordinate_from_location_sql",
    "_coordinate_pair_plausible_sql",
    "_coordinate_text_sql",
    "_is_address_overlay_stage_table_name",
    "_provider_directory_address_overlay_columns",
    "_provider_directory_address_overlay_source_columns",
    "_provider_directory_network_catalog_columns",
    "_provider_directory_network_catalog_scope_filter",
    "_provider_directory_overlay_scope_filter",
)

PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE = "provider_directory_address_overlay"
PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_PREFIX = "provider_directory_address_overlay_stage"
PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_OWNER_TOKEN_LENGTH = 12
PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_LEGACY_IDENTIFIER_HEX_LENGTH = 16
PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_NONCE_HEX_LENGTH = 10
PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_IDENTIFIER_HEX_LENGTH = (
    PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_OWNER_TOKEN_LENGTH
    + PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_NONCE_HEX_LENGTH
)
PROVIDER_DIRECTORY_ADDRESS_OVERLAY_INDEX_SUFFIXES = (
    "source_record_idx",
    "npi_idx",
    "npi_premise_key_idx",
    "address_key_idx",
    "source_idx",
    "phone_idx",
    "source_run_resource_idx",
)


def _address_overlay_stage_owner_token(run_id: str) -> str:
    token_length = monolith_override(
        "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_OWNER_TOKEN_LENGTH",
        PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_OWNER_TOKEN_LENGTH,
    )
    return hashlib.sha1(f"run:{run_id}".encode("utf-8", errors="ignore")).hexdigest()[:token_length]


def _is_address_overlay_stage_table_name(table_name: str) -> bool:
    """Accept only identifiers emitted by the overlay stage-name helper."""

    stage_prefix = monolith_override(
        "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_PREFIX",
        PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_PREFIX,
    )
    legacy_hex_length = monolith_override(
        "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_LEGACY_IDENTIFIER_HEX_LENGTH",
        PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_LEGACY_IDENTIFIER_HEX_LENGTH,
    )
    identifier_hex_length = monolith_override(
        "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_IDENTIFIER_HEX_LENGTH",
        PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_IDENTIFIER_HEX_LENGTH,
    )
    return bool(
        re.fullmatch(
            rf"{re.escape(stage_prefix)}_"
            rf"(?:[0-9a-f]{{{legacy_hex_length}}}|[0-9a-f]{{{identifier_hex_length}}})",
            table_name,
        )
    )


def _coerce_rowcount(value: Any) -> int:
    if value is None:
        return 0
    text_value = str(value)
    matches = re.findall(r"(\d+)", text_value)
    return int(matches[-1]) if matches else 0


def _coordinate_country_key_sql(country_expr: str) -> str:
    return f"regexp_replace(upper(COALESCE(({country_expr})::varchar, '')), '[^A-Z0-9]', '', 'g')"


def _coordinate_pair_plausible_sql(latitude_expr: str, longitude_expr: str, country_expr: str) -> str:
    country_key = monolith_override("_coordinate_country_key_sql", _coordinate_country_key_sql)(country_expr)
    default_us = f"{country_key} IN ('', 'US', 'USA', 'UNITEDSTATES', 'UNITEDSTATESOFAMERICA', '840', '001')"
    return f"""
        ({latitude_expr}) BETWEEN -90 AND 90
        AND ({longitude_expr}) BETWEEN -180 AND 180
        AND NOT (ABS({latitude_expr}) < 0.0000001 AND ABS({longitude_expr}) < 0.0000001)
        AND (
            NOT ({default_us})
            OR (({latitude_expr}) BETWEEN 24 AND 50 AND ({longitude_expr}) BETWEEN -125 AND -66)
            OR (({latitude_expr}) BETWEEN 51 AND 72 AND ({longitude_expr}) BETWEEN -180 AND -129)
            OR (({latitude_expr}) BETWEEN 18 AND 23 AND ({longitude_expr}) BETWEEN -161 AND -154)
            OR (({latitude_expr}) BETWEEN 17 AND 19 AND ({longitude_expr}) BETWEEN -68 AND -64)
            OR (({latitude_expr}) BETWEEN 13 AND 16 AND ({longitude_expr}) BETWEEN 144 AND 146)
            OR (({latitude_expr}) BETWEEN -15 AND -10 AND ({longitude_expr}) BETWEEN -171 AND -168)
        )
    """


def _coordinate_from_location_sql(
    latitude_expr: str,
    longitude_expr: str,
    country_expr: str,
    *,
    axis: str,
) -> str:
    if axis not in {"lat", "long"}:
        raise ValueError(f"unsupported coordinate axis: {axis}")
    numeric_re = r"^-?[0-9]+(\.[0-9]+)?$"
    raw_lat = f"({latitude_expr})::numeric"
    raw_long = f"({longitude_expr})::numeric"
    scaled_1m_lat = f"(({latitude_expr})::numeric / 1000000)"
    scaled_1m_long = f"(({longitude_expr})::numeric / 1000000)"
    scaled_10m_lat = f"(({latitude_expr})::numeric / 10000000)"
    scaled_10m_long = f"(({longitude_expr})::numeric / 10000000)"
    raw_value = raw_lat if axis == "lat" else raw_long
    scaled_1m_value = scaled_1m_lat if axis == "lat" else scaled_1m_long
    scaled_10m_value = scaled_10m_lat if axis == "lat" else scaled_10m_long
    plausible_sql_fn = monolith_override("_coordinate_pair_plausible_sql", _coordinate_pair_plausible_sql)
    numeric_guard = f"({latitude_expr}) ~ '{numeric_re}' AND ({longitude_expr}) ~ '{numeric_re}'"
    return f"""
        CASE
            WHEN {numeric_guard}
             AND {plausible_sql_fn(raw_lat, raw_long, country_expr)}
                THEN {raw_value}
            WHEN {numeric_guard}
             AND {plausible_sql_fn(scaled_1m_lat, scaled_1m_long, country_expr)}
                THEN {scaled_1m_value}
            WHEN {numeric_guard}
             AND {plausible_sql_fn(scaled_10m_lat, scaled_10m_long, country_expr)}
                THEN {scaled_10m_value}
            ELSE NULL::numeric
        END
    """


def _coordinate_text_sql(numeric_expr: str) -> str:
    return (
        "NULLIF(TRIM(TRAILING '.' FROM "
        f"TRIM(TRAILING '0' FROM ROUND(({numeric_expr})::numeric, 8)::varchar)"
        "), '')::varchar"
    )


def _provider_directory_address_overlay_columns() -> tuple[str, ...]:
    return (
        "source_record_id",
        "source_id",
        "last_seen_run_id",
        "resource_type",
        "resource_id",
        "npi",
        "address_key",
        "premise_key",
        "first_line",
        "second_line",
        "city_name",
        "state_name",
        "state_code",
        "postal_code",
        "country_code",
        "telephone_number",
        "fax_number",
        "phone_number",
        "fax_number_digits",
        "lat",
        "long",
        "formatted_address",
        "formatted_address_version",
        "formatted_address_source",
        "address_precision",
        "source_updated_at",
        "published_at",
        "member_record_ids",
        "is_telehealth_only",
    )


def _provider_directory_address_overlay_source_columns() -> tuple[str, ...]:
    """Return columns emitted directly by Provider Directory source queries."""
    excluded_columns = {
        "premise_key",
        "formatted_address",
        "formatted_address_version",
        "formatted_address_source",
        "member_record_ids",
    }
    overlay_columns_fn = monolith_override(
        "_provider_directory_address_overlay_columns",
        _provider_directory_address_overlay_columns,
    )
    return tuple(column for column in overlay_columns_fn() if column not in excluded_columns)


def _provider_directory_overlay_scope_filter(
    alias: str,
    *,
    run_id: str | None,
    source_ids: list[str] | tuple[str, ...] | None,
) -> str:
    clauses: list[str] = []
    if run_id:
        clauses.append(f"{alias}.last_seen_run_id = CAST(:run_id AS varchar)")
    if source_ids:
        clauses.append(f"{alias}.source_id = ANY(CAST(:source_ids AS varchar[]))")
    return "".join(f"\n                   AND {clause}" for clause in clauses)


def _provider_directory_network_catalog_columns() -> tuple[str, ...]:
    return (
        "source_id",
        "network_resource_id",
        "provider_directory_network_name",
        "provider_directory_network_key",
        "provider_directory_issuer_key",
        "provider_directory_issuer_network_match_key",
        "aliases",
        "refs",
        "source_resource_counts",
        "insurance_plan_ref_count",
        "practitioner_role_ref_count",
        "organization_affiliation_ref_count",
        "distinct_ref_count",
        "source_org_name",
        "source_plan_name",
        "canonical_api_base",
        "observed_at",
        "published_at",
    )


def _provider_directory_network_catalog_scope_filter(
    alias: str,
    *,
    run_id: str | None,
    source_ids: list[str] | tuple[str, ...] | None,
) -> str:
    clauses: list[str] = []
    if run_id:
        clauses.append(f"{alias}.last_seen_run_id = CAST(:run_id AS varchar)")
    if source_ids:
        clauses.append(f"{alias}.source_id = ANY(CAST(:source_ids AS varchar[]))")
    return "".join(f"\n             AND {clause}" for clause in clauses)
