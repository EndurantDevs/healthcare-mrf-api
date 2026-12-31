# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL expression helpers for address normalization, canonical keys, contact parsing, and coordinates."""

from __future__ import annotations

from collections.abc import Mapping

from db.models import db
from process import entity_address_preparation_admission as preparation_admission
from process.addresses.compat import unified_override
from process.addresses.runtime import is_env_enabled

__all__ = (
    "_ADDRESS_CHECKSUM_EXPRESSIONS_BY_FIELD",
    "_LOCATION_KEY_EXPRESSIONS_BY_FIELD",
    "address_checksum_expr",
    "address_key_expr",
    "address_role_id_expr",
    "aggregate_shard_expr",
    "alnum_norm_expr",
    "canonical_contact_number_expr",
    "contact_country_key_expr",
    "contact_digits_expr",
    "contact_extension_expr",
    "contact_main_expr",
    "coordinate_country_key_expr",
    "coordinate_from_text_pair_sql",
    "coordinate_pair_plausible_sql",
    "dedupe_key_expr",
    "is_address_canon_available",
    "is_key_v2_enabled",
    "location_key_expr",
    "npi_entity_name_expr",
    "npi_entity_subtype_expr",
    "nullish_text_expr",
    "phone_norm_expr",
    "source_id_expr",
    "source_keyable_predicate",
    "source_mask_expr",
    "source_priority_expr",
    "source_state_present_predicate",
    "source_text_present_predicate",
    "source_us_country_predicate",
    "source_zip5_present_predicate",
    "state_norm_expr",
    "street_soft_norm_expr",
    "zip5_norm_expr",
)

_ADDRESS_CHECKSUM_EXPRESSIONS_BY_FIELD = {
    "entity_type": "entity_type",
    "entity_id": "entity_id",
    "type": "type",
    "first_line": "first_line",
    "second_line": "second_line",
    "city_name": "city_name",
    "state_name": "state_name",
    "postal_code": "postal_code",
    "country_code": "country_code",
    "telephone_number": "telephone_number",
}

_LOCATION_KEY_EXPRESSIONS_BY_FIELD = {
    "entity_type": "entity_type",
    "entity_id": "entity_id",
    "npi": "npi",
    "inferred_npi": "inferred_npi",
    "address_role_id": "address_role_id",
    "row_origin": "row_origin",
    "address_key": "address_key",
    "source_id": "source_id",
    "source_record_id": "source_record_id",
    "zip5": "zip5",
    "state_code": "state_code",
    "city_norm": "city_norm",
}


async def is_address_canon_available(db_schema: str) -> bool:
    """Return whether canonical address SQL functions exist and pass V9 verification."""
    admission = unified_override("preparation_admission", preparation_admission)
    active_db = unified_override("db", db)
    regproc_name = await admission.read_scalar(
        active_db,
        "SELECT to_regprocedure(:signature);",
        signature=f"{db_schema}.addr_key_v1(text,text,text,text,text,text)",
    )
    if not (isinstance(regproc_name, str) and bool(regproc_name)):
        return False
    is_v9_ready = await admission.read_scalar(
        active_db,
        f"SELECT {db_schema}.addr_key_v1('100 Main St', 'Ste 10\u201112', 'Austin', 'TX', '78701', 'US') "
        f"IS DISTINCT FROM {db_schema}.addr_key_v1('100 Main St', 'Ste 1012', 'Austin', 'TX', '78701', 'US') "
        f"AND COALESCE({db_schema}.addr_unit_norm_v1('100 Main St', 'Room 405'), '') = 'rm405';",
    )
    if not bool(is_v9_ready):
        raise RuntimeError(f"Canonical address SQL functions in schema {db_schema} failed V9 verification probe")
    return True


def npi_entity_name_expr(alias: str = "n") -> str:
    """Build SQL expression for concatenated NPPES organization/individual entity name."""
    return (
        "NULLIF(TRIM("
        f"COALESCE({alias}.provider_organization_name, '') || ' ' || "
        f"COALESCE({alias}.provider_other_organization_name, '') || ' ' || "
        f"COALESCE({alias}.provider_first_name, '') || ' ' || "
        f"COALESCE({alias}.provider_last_name, '')"
        "), '')"
    )


def npi_entity_subtype_expr(alias: str = "n") -> str:
    """Build SQL expression mapping NPPES entity_type_code to individual or organization."""
    return (
        f"CASE WHEN {alias}.entity_type_code = 1 THEN 'individual' "
        f"WHEN {alias}.entity_type_code = 2 THEN 'organization' ELSE NULL END"
    )


def address_checksum_expr(
    expressions_by_field: Mapping[str, str] | None = None,
) -> str:
    """Build deterministic 32-bit integer checksum SQL expression over canonical address fields."""
    expression_by_field = {
        **_ADDRESS_CHECKSUM_EXPRESSIONS_BY_FIELD,
        **dict(expressions_by_field or {}),
    }
    return (
        "(('x' || substr(md5(lower(concat_ws('|', "
        f"COALESCE({expression_by_field['entity_type']}, ''), "
        f"COALESCE({expression_by_field['entity_id']}, ''), "
        f"COALESCE({expression_by_field['type']}, ''), "
        f"COALESCE({expression_by_field['first_line']}, ''), "
        f"COALESCE({expression_by_field['second_line']}, ''), "
        f"COALESCE({expression_by_field['city_name']}, ''), "
        f"COALESCE({expression_by_field['state_name']}, ''), "
        f"COALESCE({expression_by_field['postal_code']}, ''), "
        f"COALESCE({expression_by_field['country_code']}, ''), "
        f"COALESCE({expression_by_field['telephone_number']}, '')"
        "))), 1, 8))::bit(32)::int)"
    )


def alnum_norm_expr(expr: str) -> str:
    """Normalize SQL text to lowercase ASCII alphanumeric characters or NULL."""
    return f"NULLIF(regexp_replace(lower(COALESCE({expr}, '')), '[^a-z0-9]', '', 'g'), '')"


def state_norm_expr(expr: str) -> str:
    """Normalize a state text expression to trimmed uppercase or NULL."""
    return f"NULLIF(upper(trim(COALESCE({expr}, ''))), '')"


def zip5_norm_expr(expr: str) -> str:
    """Extract a 5-digit ZIP prefix from a postal code SQL expression."""
    return f"NULLIF(LEFT(regexp_replace(COALESCE({expr}, ''), '[^0-9]', '', 'g'), 5), '')"


def source_text_present_predicate(expr: str) -> str:
    """Return SQL predicate testing that address text is non-blank and non-sentinel."""
    cleaned = f"NULLIF(BTRIM(COALESCE({expr}, '')), '')"
    token = f"UPPER(REGEXP_REPLACE(BTRIM(COALESCE({expr}, '')), '[^A-Za-z0-9]+', '', 'g'))"
    return f"{cleaned} IS NOT NULL AND {token} NOT IN ('NULL', 'NONE', 'NA', 'NAN', 'UNKNOWN', 'UNSPECIFIED')"


def source_state_present_predicate(expr: str) -> str:
    """Return SQL predicate testing that a state field is non-blank and non-sentinel."""
    cleaned = f"NULLIF(BTRIM(COALESCE({expr}, '')), '')"
    token = f"UPPER(REGEXP_REPLACE(BTRIM(COALESCE({expr}, '')), '[^A-Za-z]+', '', 'g'))"
    return (
        f"{cleaned} IS NOT NULL "
        f"AND {token} NOT IN ('NULL', 'NONE', 'NA', 'NAN', 'UN', 'UNKNOWN', 'UNSPECIFIED', 'XX', 'ZZ')"
    )


def source_zip5_present_predicate(expr: str) -> str:
    """Return SQL predicate testing that a postal field yields a plausible 5-digit ZIP."""
    zip5 = zip5_norm_expr(expr)
    return f"{zip5} IS NOT NULL AND {zip5} NOT IN ('00000', '99999')"


def source_us_country_predicate(expr: str) -> str:
    """Return SQL predicate testing that a country field is empty or US."""
    token = f"UPPER(REGEXP_REPLACE(BTRIM(COALESCE({expr}, '')), '[^A-Za-z]+', '', 'g'))"
    return f"({token} = '' OR {token} IN ('US', 'USA', 'UNITEDSTATES', 'UNITEDSTATESOFAMERICA'))"


def source_keyable_predicate(
    *,
    first_line: str,
    city: str,
    state: str,
    zip_code: str,
    country: str = "'US'",
) -> str:
    """Return SQL predicate identifying source rows with enough fields to form a US address key."""
    return (
        f"{source_state_present_predicate(state)}\n"
        f"               AND {source_zip5_present_predicate(zip_code)}\n"
        f"               AND {source_us_country_predicate(country)}\n"
        "               AND (\n"
        f"                    {source_text_present_predicate(first_line)}\n"
        f"                    OR {source_text_present_predicate(city)}\n"
        "               )"
    )


def phone_norm_expr(expr: str) -> str:
    """Strip non-digits from a telephone SQL expression or return NULL."""
    return f"NULLIF(regexp_replace(COALESCE({expr}, ''), '[^0-9]', '', 'g'), '')"


def contact_main_expr(expr: str) -> str:
    """Remove trailing extension suffixes from a raw phone or fax SQL expression."""
    extension_pattern = "'[[:space:]]*(extension|ext\\.?|;ext=|#|x)[[:space:]]*[0-9]{1,16}[[:space:]]*$'"
    return f"regexp_replace(COALESCE({expr}, ''), {extension_pattern}, '', 'i')"


def contact_digits_expr(expr: str) -> str:
    """Extract only digits from the main portion of a contact number expression."""
    return f"regexp_replace({contact_main_expr(expr)}, '[^0-9]', '', 'g')"


def contact_country_key_expr(expr: str) -> str:
    """Normalize a country code SQL expression to uppercase letters."""
    return f"regexp_replace(upper(COALESCE({expr}, '')), '[^A-Z]', '', 'g')"


def canonical_contact_number_expr(expr: str, country_expr: str = "country_code") -> str:
    """Normalize US 10/11-digit or E.164 international phone numbers to canonical digits."""
    digits = contact_digits_expr(expr)
    country_key = contact_country_key_expr(country_expr)
    default_us = f"({country_key} = '' OR {country_key} IN ('US', 'USA', 'UNITEDSTATES', 'UNITEDSTATESOFAMERICA'))"
    main_number = contact_main_expr(expr)
    return (
        "CASE "
        f"WHEN {default_us} AND length({digits}) = 10 THEN {digits} "
        f"WHEN {default_us} AND length({digits}) = 11 AND left({digits}, 1) = '1' "
        f"THEN substring({digits} from 2) "
        f"WHEN BTRIM({main_number}) LIKE '+%' AND length({digits}) BETWEEN 8 AND 15 THEN {digits} "
        "ELSE NULL::varchar END"
    )


def nullish_text_expr(expr: str) -> str:
    """Normalize empty and source-system null sentinel strings to SQL NULL."""
    return (
        f"CASE WHEN LOWER(TRIM(COALESCE(({expr})::text, ''))) "
        "IN ('', 'null', 'none', 'undefined') THEN NULL "
        f"ELSE NULLIF(TRIM(({expr})::text), '') END"
    )


def coordinate_country_key_expr(expr: str) -> str:
    """Normalize a country code expression to uppercase alphanumerics for coordinate bounds."""
    return f"regexp_replace(upper(COALESCE(({expr})::varchar, '')), '[^A-Z0-9]', '', 'g')"


def coordinate_pair_plausible_sql(latitude_expr: str, longitude_expr: str, country_expr: str) -> str:
    """Build SQL predicate checking global and US/territory bounding boxes for coordinates."""
    country_key = coordinate_country_key_expr(country_expr)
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


def coordinate_from_text_pair_sql(
    latitude_expr: str,
    longitude_expr: str,
    country_expr: str,
    *,
    axis: str,
) -> str:
    """Parse raw or microdegree-scaled text coordinate pairs into plausible numeric values."""
    if axis not in {"lat", "long"}:
        raise ValueError(f"unsupported coordinate axis: {axis}")
    numeric_re = r"^-?[0-9]+(\.[0-9]+)?$"
    raw_lat = f"({latitude_expr})::numeric"
    raw_long = f"({longitude_expr})::numeric"
    scaled_1m_lat = f"(({latitude_expr})::numeric / 1000000)"
    scaled_1m_long = f"(({longitude_expr})::numeric / 1000000)"
    scaled_10m_lat = f"(({latitude_expr})::numeric / 10000000)"
    scaled_10m_long = f"(({longitude_expr})::numeric / 10000000)"
    raw_coord = raw_lat if axis == "lat" else raw_long
    scaled_1m_coord = scaled_1m_lat if axis == "lat" else scaled_1m_long
    scaled_10m_coord = scaled_10m_lat if axis == "lat" else scaled_10m_long
    numeric_guard = f"({latitude_expr}) ~ '{numeric_re}' AND ({longitude_expr}) ~ '{numeric_re}'"
    return f"""
        CASE
            WHEN {numeric_guard}
             AND {coordinate_pair_plausible_sql(raw_lat, raw_long, country_expr)}
                THEN {raw_coord}
            WHEN {numeric_guard}
             AND {coordinate_pair_plausible_sql(scaled_1m_lat, scaled_1m_long, country_expr)}
                THEN {scaled_1m_coord}
            WHEN {numeric_guard}
             AND {coordinate_pair_plausible_sql(scaled_10m_lat, scaled_10m_long, country_expr)}
                THEN {scaled_10m_coord}
            ELSE NULL::numeric
        END
    """


def contact_extension_expr(expr: str) -> str:
    """Extract numeric phone/fax extension digits from a contact SQL expression."""
    extension_pattern = "'(extension|ext\\.?|;ext=|#|x)[[:space:]]*[0-9]{1,16}[[:space:]]*$'"
    extract_pattern = "'^.*(extension|ext\\.?|;ext=|#|x)[[:space:]]*([0-9]{1,16})[[:space:]]*$'"
    return (
        "CASE "
        f"WHEN COALESCE({expr}, '') ~* {extension_pattern} "
        f"THEN NULLIF(regexp_replace(COALESCE({expr}, ''), {extract_pattern}, '\\2', 'i'), '')::varchar "
        "ELSE NULL::varchar END"
    )


def source_priority_expr(expr: str) -> str:
    """Map an address_source SQL expression to its precedence rank."""
    return (
        "CASE "
        f"WHEN {expr} = 'nppes' THEN 0 "
        f"WHEN {expr} = 'cms_doctors' THEN 1 "
        f"WHEN {expr} = 'provider_enrollment_ffs' THEN 2 "
        f"WHEN {expr} = 'provider_enrollment_ffs_address' THEN 3 "
        f"WHEN {expr} LIKE 'facility_anchor:%' THEN 4 "
        f"WHEN {expr} = 'mrf' THEN 5 "
        f"WHEN {expr} = 'provider_directory_fhir' THEN 6 WHEN {expr} = 'cms_npd' THEN 7 "
        "ELSE 9 END"
    )


def source_id_expr(expr: str) -> str:
    """Map an address_source SQL expression to its numeric source identifier."""
    return (
        "CASE "
        f"WHEN {expr} = 'nppes' THEN 1 "
        f"WHEN {expr} = 'mrf' THEN 2 "
        f"WHEN {expr} = 'cms_doctors' THEN 3 "
        f"WHEN {expr} = 'provider_enrollment_ffs' THEN 4 "
        f"WHEN {expr} = 'provider_enrollment_ffs_address' THEN 5 "
        f"WHEN {expr} LIKE 'facility_anchor:%' THEN 6 "
        f"WHEN {expr} = 'ptg' THEN 7 "
        f"WHEN {expr} = 'provider_directory_fhir' THEN 8 WHEN {expr} = 'cms_npd' THEN 9 "
        "ELSE 0 END"
    )


def source_mask_expr(expr: str) -> str:
    """Map an address_source SQL expression to its single-bit provenance bitmask."""
    return (
        "CASE "
        f"WHEN {expr} = 'nppes' THEN 1::bigint "
        f"WHEN {expr} = 'mrf' THEN 2::bigint "
        f"WHEN {expr} = 'cms_doctors' THEN 4::bigint "
        f"WHEN {expr} = 'provider_enrollment_ffs' THEN 8::bigint "
        f"WHEN {expr} = 'provider_enrollment_ffs_address' THEN 16::bigint "
        f"WHEN {expr} LIKE 'facility_anchor:%' THEN 32::bigint "
        f"WHEN {expr} = 'ptg' THEN 64::bigint "
        f"WHEN {expr} = 'provider_directory_fhir' THEN 128::bigint WHEN {expr} = 'cms_npd' THEN 256::bigint "
        "ELSE 0::bigint END"
    )


def address_role_id_expr(expr: str) -> str:
    """Map a normalized address role label to its numeric role identifier."""
    return (
        "CASE "
        f"WHEN {expr} = 'primary' THEN 1 "
        f"WHEN {expr} = 'mail' THEN 2 "
        f"WHEN {expr} = 'secondary' THEN 3 "
        f"WHEN {expr} = 'practice' THEN 4 "
        f"WHEN {expr} = 'site' THEN 5 "
        f"WHEN {expr} = 'billing' THEN 6 "
        f"WHEN {expr} = 'inferred' THEN 7 "
        "ELSE 0 END"
    )


def location_key_expr(
    expressions_by_field: Mapping[str, str] | None = None,
) -> str:
    """Build deterministic SHA-256 hex location_key SQL expression for unified rows."""
    expression_by_field = {
        **_LOCATION_KEY_EXPRESSIONS_BY_FIELD,
        **dict(expressions_by_field or {}),
    }
    identity = (
        "CASE WHEN "
        f"{expression_by_field['address_key']} IS NOT NULL THEN concat_ws('|', "
        "'v1', "
        f"COALESCE({expression_by_field['entity_type']}, ''), "
        f"COALESCE({expression_by_field['entity_id']}, ''), "
        f"COALESCE({expression_by_field['npi']}::text, ''), "
        f"COALESCE({expression_by_field['inferred_npi']}::text, ''), "
        "''::text, "
        f"COALESCE({expression_by_field['address_role_id']}::text, ''), "
        f"COALESCE({expression_by_field['row_origin']}, ''), "
        f"COALESCE({expression_by_field['address_key']}::text, '')) "
        "ELSE concat_ws('|', "
        "'v1', 'fallback', "
        f"COALESCE({expression_by_field['entity_type']}, ''), "
        f"COALESCE({expression_by_field['entity_id']}, ''), "
        f"COALESCE({expression_by_field['npi']}::text, ''), "
        f"COALESCE({expression_by_field['inferred_npi']}::text, ''), "
        "''::text, "
        f"COALESCE({expression_by_field['address_role_id']}::text, ''), "
        f"COALESCE({expression_by_field['row_origin']}, ''), "
        f"COALESCE({expression_by_field['source_id']}::text, ''), "
        f"COALESCE({expression_by_field['source_record_id']}, ''), "
        f"COALESCE({expression_by_field['zip5']}, ''), "
        f"COALESCE({expression_by_field['state_code']}, ''), "
        f"COALESCE({expression_by_field['city_norm']}, '')) END"
    )
    return f"encode(sha256(convert_to(({identity}), 'UTF8')), 'hex')"


def street_soft_norm_expr(expr: str) -> str:
    """Canonicalize common street word variants so cross-source evidence can converge."""
    return (
        "regexp_replace("
        "regexp_replace("
        "regexp_replace("
        "regexp_replace("
        "regexp_replace("
        "regexp_replace("
        "regexp_replace("
        "regexp_replace("
        "regexp_replace("
        "regexp_replace("
        "regexp_replace("
        "regexp_replace(' ' || lower(COALESCE("
        f"{expr}"
        ", '')) || ' ', "
        "'\\mwest\\M', ' w ', 'g'), "
        "'\\meast\\M', ' e ', 'g'), "
        "'\\mnorth\\M', ' n ', 'g'), "
        "'\\msouth\\M', ' s ', 'g'), "
        "'\\mstreet\\M', ' st ', 'g'), "
        "'\\mavenue\\M', ' ave ', 'g'), "
        "'\\mroad\\M', ' rd ', 'g'), "
        "'\\mboulevard\\M', ' blvd ', 'g'), "
        "'\\mdrive\\M', ' dr ', 'g'), "
        "'\\mlane\\M', ' ln ', 'g'), "
        "'\\mhighway\\M', ' hwy ', 'g'), "
        "'[^a-z0-9]', '', 'g')"
    )


def address_key_expr(
    db_schema: str,
    available: bool,
    *,
    address_source: str | None = None,
    table_alias: str | None = None,
) -> str:
    """Build SQL expression computing a canonical address_key UUID when canon functions exist."""

    def col(name: str) -> str:
        """Qualify one address column for generated SQL."""
        return f"{table_alias}.{name}" if table_alias else name

    if available:
        # Intentional in-DB fallback: this expression runs inside SQL materialization pipelines.
        fallback = (
            f"{db_schema}.addr_key_v1("
            f"{col('first_line')}, {col('second_line')}, {col('city_name')}, "
            f"{col('state_name')}, {col('postal_code')}, {col('country_code')}"
            ")"
        )
    else:
        fallback = "NULL::uuid"
    if address_source:
        return f"CASE WHEN {address_source} = 'ptg' THEN NULL::uuid ELSE {fallback} END"
    return fallback


def is_key_v2_enabled() -> bool:
    """Return whether the legacy key-v2 environment flag is enabled."""
    env_enabled = unified_override("_is_env_enabled", is_env_enabled)
    return env_enabled("HLTHPRT_ENTITY_ADDRESS_UNIFIED_KEY_V2", False)


def dedupe_key_expr(is_address_canon_available: bool) -> str:
    """Return the SQL deduplication key column name used during materialization."""
    del is_address_canon_available
    return "location_key"


def aggregate_shard_expr(dedupe_key_expr: str, aggregate_shards: int) -> str:
    """Return the non-negative hashtext shard bucket expression for aggregation."""
    shards = max(int(aggregate_shards), 1)
    return f"((hashtext({dedupe_key_expr}) % {shards} + {shards}) % {shards})"
