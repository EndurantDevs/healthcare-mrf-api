# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Lossless content-key collapse SQL for the Provider Directory address overlay."""

from __future__ import annotations

OVERLAY_MEMBER_COLUMN = "member_record_ids"
FHIR_RECORD_PREFIX = "provider_directory_fhir:"


def extract_fhir_record_source_ids(record_ids) -> tuple[str, ...] | None:
    """Return sorted unique source IDs when every record ID encodes a FHIR source ID."""
    source_ids: set[str] = set()
    for record_id in record_ids:
        if not isinstance(record_id, str) or not record_id.startswith(FHIR_RECORD_PREFIX):
            return None
        parts = record_id.split(":", 3)
        if len(parts) < 4 or not parts[2]:
            return None
        source_ids.add(parts[2])
    return tuple(sorted(source_ids)) if source_ids else None


OVERLAY_CONTENT_KEY_COLUMNS = (
    "source_id",
    "last_seen_run_id",
    "resource_type",
    "npi",
    "address_key",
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
    "address_precision",
    "is_telehealth_only",
)

OVERLAY_RAW_SOURCE_COLUMNS = (
    "source_record_id",
    "source_id",
    "last_seen_run_id",
    "resource_type",
    "resource_id",
    "npi",
    "address_key",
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
    "address_precision",
    "source_updated_at",
    "published_at",
    "is_telehealth_only",
)

REKEY_CONTENT_KEY_COLUMNS = (
    *OVERLAY_CONTENT_KEY_COLUMNS,
    "formatted_address",
    "formatted_address_version",
    "formatted_address_source",
)

COMPACT_CONTENT_KEY_COLUMNS = (
    *REKEY_CONTENT_KEY_COLUMNS,
    "premise_key",
)


def member_array_sql(overlay_alias: str) -> str:
    """Return a non-empty varchar[] of member record IDs for one overlay row."""
    return (
        f"COALESCE(NULLIF({overlay_alias}.{OVERLAY_MEMBER_COLUMN}, ARRAY[]::varchar[]), "
        f"ARRAY[{overlay_alias}.source_record_id])"
    )


def member_resource_id_sql(overlay_alias: str, member_expr: str) -> str:
    """Resolve the FHIR resource ID for an expanded overlay member record ID."""
    return (
        f"CASE WHEN {member_expr} IS NOT DISTINCT FROM {overlay_alias}.source_record_id "
        f"THEN {overlay_alias}.resource_id "
        f"ELSE COALESCE(NULLIF(split_part({member_expr}, ':', 4), ''), {overlay_alias}.resource_id) "
        "END"
    )


def singleton_resource_guard_sql(
    overlay_alias: str,
    *,
    member_expr: str | None = None,
    resource_id_expr: str | None = None,
) -> str:
    """Keep rows whose resource_id cannot round-trip via split_part(:, 4) strictly singleton."""
    record_expr = member_expr or f"{overlay_alias}.source_record_id"
    res_expr = resource_id_expr or f"{overlay_alias}.resource_id"
    return (
        f"CASE WHEN NULLIF(split_part({record_expr}, ':', 4), '') IS DISTINCT FROM {res_expr} "
        f"THEN {record_expr} ELSE '' END"
    )


def member_dataset_exists_sql(
    overlay_alias: str,
    dataset_resource_ref: str,
    dataset_id_expr: str,
    *,
    has_member_record_ids: bool = True,
    use_c_collation: bool = False,
) -> str:
    """Return an index-pushable EXISTS predicate verifying at least one member exists in dataset_resource."""
    coll = ' COLLATE "C"' if use_c_collation else ""
    representative_exists = (
        f"EXISTS (SELECT 1 FROM {dataset_resource_ref} AS dataset_resource "
        f"WHERE dataset_resource.dataset_id = {dataset_id_expr} "
        f"AND dataset_resource.resource_type{coll} = {overlay_alias}.resource_type{coll} "
        f"AND dataset_resource.resource_id{coll} = {overlay_alias}.resource_id{coll} OFFSET 0)"
    )
    if not has_member_record_ids:
        return representative_exists
    fallback_exists = (
        f"EXISTS (SELECT 1 FROM {dataset_resource_ref} AS dataset_resource "
        f"WHERE dataset_resource.dataset_id = {dataset_id_expr} "
        f"AND dataset_resource.resource_type{coll} = {overlay_alias}.resource_type{coll} "
        f"AND dataset_resource.resource_id{coll} = ANY(ARRAY("
        f"SELECT COALESCE(NULLIF(split_part(member.source_record_id, ':', 4), ''), {overlay_alias}.resource_id){coll} "
        f"FROM unnest({overlay_alias}.{OVERLAY_MEMBER_COLUMN}) AS member(source_record_id) "
        f"WHERE member.source_record_id IS DISTINCT FROM {overlay_alias}.source_record_id"
        ")) OFFSET 0)"
    )
    return f"({representative_exists} OR ({overlay_alias}.{OVERLAY_MEMBER_COLUMN} IS NOT NULL AND {fallback_exists}))"


def collapse_component_select_sql(raw_select_sql: str, duplicate_order: str) -> str:
    """Deduplicate by source_record_id, normalize logical modality, then collapse identical rows."""
    raw_columns_sql = ", ".join(OVERLAY_RAW_SOURCE_COLUMNS)
    normalized_cols_sql = ", ".join(
        "BOOL_AND(COALESCE(deduped_raw.is_telehealth_only, false)) "
        "OVER (PARTITION BY deduped_raw.source_id, deduped_raw.npi, deduped_raw.address_key) "
        "AS is_telehealth_only"
        if col == "is_telehealth_only"
        else f"deduped_raw.{col}"
        for col in OVERLAY_RAW_SOURCE_COLUMNS
    )
    group_by_sql = ", ".join((*OVERLAY_CONTENT_KEY_COLUMNS, singleton_resource_guard_sql("deduped_overlay")))
    return (
        "SELECT "
        "MIN(deduped_overlay.source_record_id)::varchar AS source_record_id, "
        "deduped_overlay.source_id, "
        "deduped_overlay.last_seen_run_id, "
        "deduped_overlay.resource_type, "
        "(MIN(ARRAY[deduped_overlay.source_record_id, deduped_overlay.resource_id]))[2]::varchar AS resource_id, "
        "deduped_overlay.npi, "
        "deduped_overlay.address_key, "
        "deduped_overlay.first_line, "
        "deduped_overlay.second_line, "
        "deduped_overlay.city_name, "
        "deduped_overlay.state_name, "
        "deduped_overlay.state_code, "
        "deduped_overlay.postal_code, "
        "deduped_overlay.country_code, "
        "deduped_overlay.telephone_number, "
        "deduped_overlay.fax_number, "
        "deduped_overlay.phone_number, "
        "deduped_overlay.fax_number_digits, "
        "deduped_overlay.lat, "
        "deduped_overlay.long, "
        "deduped_overlay.address_precision, "
        "MAX(deduped_overlay.source_updated_at) AS source_updated_at, "
        "MAX(deduped_overlay.published_at) AS published_at, "
        "COALESCE(deduped_overlay.is_telehealth_only, false)::boolean AS is_telehealth_only, "
        "CASE WHEN COUNT(*) > 1 "
        "THEN ARRAY_AGG(deduped_overlay.source_record_id ORDER BY deduped_overlay.source_record_id)::varchar[] "
        f"ELSE NULL::varchar[] END AS {OVERLAY_MEMBER_COLUMN} "
        "FROM ("
        f"SELECT {normalized_cols_sql} FROM ("
        f"SELECT DISTINCT ON (source_record_id) {raw_columns_sql} "
        f"FROM ({raw_select_sql}) AS raw_overlay "
        f"ORDER BY source_record_id, {duplicate_order}"
        ") AS deduped_raw"
        ") AS deduped_overlay "
        f"GROUP BY {group_by_sql}"
    )
