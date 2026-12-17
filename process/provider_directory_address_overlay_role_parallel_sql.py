# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""SQL templates and scratch DDL for hash-partitioned PractitionerRole overlay inserts."""

from __future__ import annotations

from typing import Any

from process import provider_directory_address_overlay_collapse as overlay_collapse

_EMPTY_KEYED_PARTITION_SQL = (
    "(SELECT NULL::varchar AS source_id, NULL::varchar AS resource_id, "
    "NULL::uuid AS address_key, NULL::text AS row_version WHERE FALSE)"
)
_FINAL_CONSTANT_KEY_COLUMNS = frozenset({"resource_type", "address_precision"})
_FINAL_LEADING_GROUP_COLUMNS = ("npi", "address_key")

LOCATION_SCRATCH_COLUMNS_SQL = """
    part_id smallint NOT NULL,
    source_id varchar NOT NULL,
    loc_res_id varchar NOT NULL,
    raw_address_key uuid,
    loc_xmin text NOT NULL,
    first_line varchar,
    second_line varchar,
    city_name varchar,
    state_name varchar,
    state_code varchar,
    postal_code varchar,
    country_code varchar,
    telephone_number varchar,
    fax_number varchar,
    phone_number varchar,
    fax_number_digits varchar,
    lat numeric,
    long numeric,
    loc_updated_at timestamp without time zone
""".strip()

KEYED_SCRATCH_COLUMNS_SQL = """
    part_id smallint NOT NULL,
    source_id varchar NOT NULL,
    resource_id varchar NOT NULL,
    address_key uuid NOT NULL,
    row_version text
""".strip()

ROLE_SCRATCH_COLUMNS_SQL = """
    part_id smallint NOT NULL,
    source_id varchar NOT NULL,
    last_seen_run_id varchar,
    npi bigint NOT NULL,
    loc_res_id varchar NOT NULL,
    role_phone text,
    role_fax text,
    prac_phone text,
    prac_fax text,
    singleton_guard varchar NOT NULL,
    role_ids varchar[] NOT NULL,
    max_role_updated_at timestamp without time zone,
    has_null_role_updated_at boolean NOT NULL,
    max_prac_updated_at timestamp without time zone
""".strip()

FINAL_SCRATCH_COLUMNS_SQL = """
    part_id smallint NOT NULL,
    source_id varchar NOT NULL,
    last_seen_run_id varchar,
    npi bigint NOT NULL,
    loc_res_id varchar NOT NULL,
    singleton_guard varchar NOT NULL,
    role_ids varchar[] NOT NULL,
    address_key uuid NOT NULL,
    first_line varchar,
    second_line varchar,
    city_name varchar,
    state_name varchar,
    state_code varchar,
    postal_code varchar,
    country_code varchar,
    telephone_number varchar,
    fax_number varchar,
    phone_number varchar,
    fax_number_digits varchar,
    lat numeric,
    long numeric,
    source_updated_at timestamp without time zone
""".strip()

_LOCATION_FILTER_CLAUSES_SQL = """
   (loc.status IS NULL OR lower(loc.status) <> 'inactive')
   AND NULLIF(TRIM(loc.first_line), '') IS NOT NULL
   AND NULLIF(TRIM(loc.city_name), '') IS NOT NULL
   AND NULLIF(TRIM(loc.postal_code), '') IS NOT NULL
   AND (loc.source_id <> 'cms-npd' OR (
        lower(COALESCE(loc.mode, '')) <> 'kind'
        AND CASE
            WHEN jsonb_typeof(COALESCE(loc.addresses::jsonb, '[]'::jsonb)) = 'array' THEN EXISTS (
                SELECT 1
                  FROM jsonb_array_elements(COALESCE(loc.addresses::jsonb, '[]'::jsonb)) AS physical_address(value)
                 WHERE lower(physical_address.value->>'use') = 'work'
                   AND lower(physical_address.value->>'type') IN ('physical', 'both')
            )
            ELSE FALSE
        END
   ))
""".strip()

_LOCATION_SELECT_COLUMNS_SQL = """
    loc.source_id::varchar AS source_id,
    loc.resource_id::varchar AS loc_res_id,
    CASE
        WHEN loc.address_key ~* '{uuid_re}' THEN loc.address_key::uuid
    END AS raw_address_key,
    {loc_xmin_expr} AS loc_xmin,
    loc.first_line::varchar AS first_line,
    loc.second_line::varchar AS second_line,
    loc.city_name::varchar AS city_name,
    COALESCE(NULLIF(loc.state_name, ''), loc.state_code)::varchar AS state_name,
    loc.state_code::varchar AS state_code,
    loc.postal_code::varchar AS postal_code,
    {location_country_expr}::varchar AS country_code,
    loc.telephone_number::varchar AS telephone_number,
    loc.fax_number::varchar AS fax_number,
    loc.phone_number::varchar AS phone_number,
    loc.fax_number_digits::varchar AS fax_number_digits,
    {location_lat_expr} AS lat,
    {location_long_expr} AS long,
    loc.updated_at AS loc_updated_at
""".strip()

_LOCATION_PARTITION_INSERT_SQL_TEMPLATE = (
    """
INSERT INTO {partition_table_ref} (
    part_id,
    source_id,
    loc_res_id,
    raw_address_key,
    loc_xmin,
    first_line,
    second_line,
    city_name,
    state_name,
    state_code,
    postal_code,
    country_code,
    telephone_number,
    fax_number,
    phone_number,
    fax_number_digits,
    lat,
    long,
    loc_updated_at
)
SELECT
    {loc_part_expr} AS part_id,
"""
    + _LOCATION_SELECT_COLUMNS_SQL
    + """
  FROM {location_table} AS loc
 WHERE """
    + _LOCATION_FILTER_CLAUSES_SQL
    + """{ctid_clause}{source_scope};
"""
).strip()

_SELECTIVE_LOCATION_INSERT_SQL_TEMPLATE = (
    """
INSERT INTO {loc_child_ref} (
    part_id,
    source_id,
    loc_res_id,
    raw_address_key,
    loc_xmin,
    first_line,
    second_line,
    city_name,
    state_name,
    state_code,
    postal_code,
    country_code,
    telephone_number,
    fax_number,
    phone_number,
    fax_number_digits,
    lat,
    long,
    loc_updated_at
)
WITH needed_locs AS MATERIALIZED (
    SELECT DISTINCT source_id, loc_res_id
      FROM {role_child_ref}
)
SELECT
    {part_id}::smallint AS part_id,
"""
    + _LOCATION_SELECT_COLUMNS_SQL
    + """
  FROM needed_locs AS needed
  JOIN {location_table} AS loc
    ON loc.source_id = needed.source_id
   AND loc.resource_id = needed.loc_res_id
 WHERE """
    + _LOCATION_FILTER_CLAUSES_SQL
    + """;
"""
).strip()

_SELECTIVE_KEY_INSERT_SQL_TEMPLATE = """
INSERT INTO {keyed_child_ref} (
    part_id,
    source_id,
    resource_id,
    address_key,
    row_version
)
WITH needed_locs AS MATERIALIZED (
    SELECT DISTINCT source_id, loc_res_id
      FROM {role_child_ref}
)
SELECT
    {part_id}::smallint AS part_id,
    keyed.source_id::varchar AS source_id,
    keyed.resource_id::varchar AS resource_id,
    keyed.address_key::uuid AS address_key,
    keyed.row_version::text AS row_version
  FROM needed_locs AS needed
  JOIN {location_key_table} AS keyed
    ON keyed.source_id = needed.source_id
   AND keyed.resource_id = needed.loc_res_id
 WHERE keyed.address_key IS NOT NULL
   AND keyed.address_key ~* '{uuid_re}';
""".strip()

_KEY_PARTITION_INSERT_SQL_TEMPLATE = """
INSERT INTO {partition_table_ref} (
    part_id,
    source_id,
    resource_id,
    address_key,
    row_version
)
SELECT
    {loc_part_expr} AS part_id,
    keyed.source_id::varchar AS source_id,
    keyed.resource_id::varchar AS resource_id,
    keyed.address_key::uuid AS address_key,
    keyed.row_version::text AS row_version
  FROM {location_key_table} AS keyed
 WHERE keyed.address_key IS NOT NULL
   AND keyed.address_key ~* '{uuid_re}'{ctid_clause}{source_scope};
""".strip()

_STAGE1_INSERT_SQL_TEMPLATE = """
INSERT INTO {partition_table_ref} (
    part_id,
    source_id,
    last_seen_run_id,
    npi,
    loc_res_id,
    role_phone,
    role_fax,
    prac_phone,
    prac_fax,
    singleton_guard,
    role_ids,
    max_role_updated_at,
    has_null_role_updated_at,
    max_prac_updated_at
)
WITH raw_slice AS MATERIALIZED (
    SELECT
        role.source_id::varchar AS source_id,
        role.last_seen_run_id::varchar AS last_seen_run_id,
        role.resource_id::varchar AS resource_id,
        role.npi AS role_npi,
        NULLIF(regexp_replace(COALESCE(role.practitioner_ref, ''), '^.*/', ''), '') AS prac_res_id,
        role.location_refs,
        role.healthcare_service_refs,
        {role_phone_expr} AS role_phone,
        {role_fax_expr} AS role_fax,
        role.updated_at AS role_updated_at
      FROM {practitioner_role_table} AS role
     WHERE role.active IS DISTINCT FROM false
       AND (role.source_id <> 'cms-npd' OR role.practitioner_ref ~ '^Practitioner/[A-Za-z0-9.-]{{1,64}}$')
       AND NULLIF(regexp_replace(COALESCE(role.practitioner_ref, ''), '^.*/', ''), '') IS NOT NULL
       {ctid_clause}{component_scope}
),
distinct_pracs AS MATERIALIZED (
    SELECT DISTINCT source_id, prac_res_id
      FROM raw_slice
),
prac_lookup AS MATERIALIZED (
    SELECT
        practitioner.source_id::varchar AS source_id,
        practitioner.resource_id::varchar AS prac_res_id,
        practitioner.npi AS prac_npi,
        practitioner.updated_at AS prac_updated_at,
        {prac_phone_expr} AS prac_phone,
        {prac_fax_expr} AS prac_fax
      FROM distinct_pracs AS dp
      JOIN {practitioner_table} AS practitioner
        ON practitioner.source_id = dp.source_id
       AND practitioner.resource_id = dp.prac_res_id
       AND practitioner.active IS DISTINCT FROM false
),
expanded AS (
    SELECT
        role.source_id,
        role.last_seen_run_id,
        COALESCE(prac.prac_npi, role.role_npi)::bigint AS npi,
        lref.loc_res_id::varchar AS loc_res_id,
        role.role_phone,
        role.role_fax,
        prac.prac_phone,
        prac.prac_fax,
        CASE
            WHEN NULLIF(split_part({member_id_expr}, ':', 4), '') IS DISTINCT FROM role.resource_id
            THEN {member_id_expr}::varchar
            ELSE ''::varchar
        END AS singleton_guard,
        role.resource_id,
        role.role_updated_at,
        prac.prac_updated_at
      FROM raw_slice AS role
      JOIN prac_lookup AS prac
        ON prac.source_id = role.source_id
       AND prac.prac_res_id = role.prac_res_id
      CROSS JOIN LATERAL (
          SELECT DISTINCT NULLIF(regexp_replace(location_ref.value, '^.*/', ''), '') AS loc_res_id
            FROM (
                {component_role_location_refs_sql}
            ) AS location_ref(value)
           WHERE (role.source_id <> 'cms-npd' OR location_ref.value ~ '^Location/[A-Za-z0-9.-]{{1,64}}$')
      ) AS lref
     WHERE COALESCE(prac.prac_npi, role.role_npi) BETWEEN 1000000000 AND 9999999999
       AND lref.loc_res_id IS NOT NULL
)
SELECT
    {loc_part_expr} AS part_id,
    source_id,
    last_seen_run_id,
    npi,
    loc_res_id,
    role_phone,
    role_fax,
    prac_phone,
    prac_fax,
    singleton_guard,
    array_agg(DISTINCT resource_id)::varchar[] AS role_ids,
    max(role_updated_at) AS max_role_updated_at,
    bool_or(role_updated_at IS NULL) AS has_null_role_updated_at,
    max(CASE WHEN role_updated_at IS NULL THEN prac_updated_at END) AS max_prac_updated_at
  FROM expanded
 GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9, 10;
""".strip()

_STAGE2A_JOIN_SQL_TEMPLATE = """
INSERT INTO {final_parent_ref} (
    part_id,
    source_id,
    last_seen_run_id,
    npi,
    loc_res_id,
    singleton_guard,
    role_ids,
    address_key,
    first_line,
    second_line,
    city_name,
    state_name,
    state_code,
    postal_code,
    country_code,
    telephone_number,
    fax_number,
    phone_number,
    fax_number_digits,
    lat,
    long,
    source_updated_at
)
SELECT
    {final_part_expr} AS part_id,
    part_row.source_id,
    part_row.last_seen_run_id,
    part_row.npi,
    part_row.loc_res_id,
    part_row.singleton_guard,
    part_row.role_ids,
    loc.address_key,
    loc.first_line,
    loc.second_line,
    loc.city_name,
    loc.state_name,
    loc.state_code,
    loc.postal_code,
    loc.country_code,
    COALESCE(
        CASE WHEN loc.phone_number IS NOT NULL THEN loc.telephone_number END,
        part_row.role_phone,
        part_row.prac_phone
    )::varchar AS telephone_number,
    COALESCE(
        part_row.role_fax,
        loc.fax_number,
        part_row.prac_fax
    )::varchar AS fax_number,
    COALESCE(
        loc.phone_number,
        {role_phone_number_expr},
        {practitioner_phone_number_expr}
    )::varchar AS phone_number,
    COALESCE(
        {role_fax_number_expr},
        loc.fax_number_digits,
        {practitioner_fax_number_expr}
    )::varchar AS fax_number_digits,
    loc.lat,
    loc.long,
    GREATEST(
        part_row.max_role_updated_at,
        CASE
            WHEN part_row.has_null_role_updated_at
            THEN COALESCE(loc.loc_updated_at, part_row.max_prac_updated_at)
        END
    ) AS source_updated_at
  FROM {role_child_ref} AS part_row
  JOIN (
      SELECT
          loc_part.source_id,
          loc_part.loc_res_id,
          COALESCE(
              loc_part.raw_address_key,
              keyed.address_key,
              {qschema}.addr_key_v1(
                  loc_part.first_line,
                  loc_part.second_line,
                  loc_part.city_name,
                  loc_part.state_name,
                  loc_part.postal_code,
                  loc_part.country_code
              )
          ) AS address_key,
          loc_part.first_line,
          loc_part.second_line,
          loc_part.city_name,
          loc_part.state_name,
          loc_part.state_code,
          loc_part.postal_code,
          loc_part.country_code,
          loc_part.telephone_number,
          loc_part.fax_number,
          loc_part.phone_number,
          loc_part.fax_number_digits,
          loc_part.lat,
          loc_part.long,
          loc_part.loc_updated_at
        FROM {loc_child_ref} AS loc_part
        LEFT JOIN {keyed_child_ref} AS keyed
          ON keyed.source_id = loc_part.source_id
         AND keyed.resource_id = loc_part.loc_res_id
         AND keyed.row_version = loc_part.loc_xmin
      OFFSET 0
  ) AS loc
    ON loc.source_id = part_row.source_id
   AND loc.loc_res_id = part_row.loc_res_id
 WHERE loc.address_key IS NOT NULL;
""".strip()

_STAGE2B_SELECT_SQL_TEMPLATE = """
WITH grouped AS (
    SELECT
        loc_joined.source_id,
        loc_joined.last_seen_run_id,
        'PractitionerRole'::varchar AS resource_type,
        loc_joined.npi,
        loc_joined.address_key,
        loc_joined.first_line,
        loc_joined.second_line,
        loc_joined.city_name,
        loc_joined.state_name,
        loc_joined.state_code,
        loc_joined.postal_code,
        loc_joined.country_code,
        loc_joined.telephone_number,
        loc_joined.fax_number,
        loc_joined.phone_number,
        loc_joined.fax_number_digits,
        loc_joined.lat,
        loc_joined.long,
        'street'::varchar AS address_precision,
        MAX(loc_joined.source_updated_at) AS source_updated_at,
        jsonb_agg(jsonb_build_array(loc_joined.loc_res_id, to_jsonb(loc_joined.role_ids))) AS member_chunks
      FROM {final_child_ref} AS loc_joined
     GROUP BY {group_by_columns}
)
SELECT
    members.source_record_id,
    grouped.source_id,
    grouped.last_seen_run_id,
    grouped.resource_type,
    members.resource_id,
    grouped.npi,
    grouped.address_key,
    grouped.first_line,
    grouped.second_line,
    grouped.city_name,
    grouped.state_name,
    grouped.state_code,
    grouped.postal_code,
    grouped.country_code,
    grouped.telephone_number,
    grouped.fax_number,
    grouped.phone_number,
    grouped.fax_number_digits,
    grouped.lat,
    grouped.long,
    grouped.address_precision,
    grouped.source_updated_at,
    {published_at_expr} AS published_at,
    members.{member_column}
  FROM grouped
  CROSS JOIN LATERAL (
      SELECT
          MIN(member_row.member_id)::varchar AS source_record_id,
          (MIN(ARRAY[member_row.member_id, member_row.role_id]))[2]::varchar AS resource_id,
          CASE
              WHEN COUNT(DISTINCT member_row.member_id) > 1
              THEN ARRAY_AGG(DISTINCT member_row.member_id ORDER BY member_row.member_id)::varchar[]
              ELSE NULL::varchar[]
          END AS {member_column}
        FROM (
            SELECT
                ('provider_directory_fhir:practitioner_role:' || grouped.source_id || ':' ||
                    role_elem.role_id || ':' || (chunk.value->>0))::varchar AS member_id,
                role_elem.role_id::varchar AS role_id
              FROM jsonb_array_elements(grouped.member_chunks) AS chunk(value)
              CROSS JOIN LATERAL jsonb_array_elements_text(chunk.value->1) AS role_elem(role_id)
        ) AS member_row
  ) AS members
""".strip()


def _partition_mask(partition_count: int) -> int:
    if partition_count <= 0 or (partition_count & (partition_count - 1)) != 0:
        raise ValueError(f"partition_count must be a positive power of two, got {partition_count}")
    return partition_count - 1


def location_hash_part_expr(source_expr: str, loc_id_expr: str, partition_count: int) -> str:
    """Return a deterministic, overflow-free hash bucket expression in [0, partition_count)."""
    mask = _partition_mask(partition_count)
    return f"(hashtextextended(({loc_id_expr})::text, hashtext(({source_expr})::text)::bigint) & {mask})::smallint"


def address_key_hash_part_expr(address_key_expr: str, partition_count: int) -> str:
    """Return a deterministic, overflow-free address_key hash bucket expression in [0, partition_count)."""
    mask = _partition_mask(partition_count)
    return f"(uuid_hash_extended({address_key_expr}, 0) & {mask})::smallint"


def telecom_lookup_sql(column_expr: str, system: str) -> str:
    """Extract the first non-blank phone or fax value only when a JSON array is non-empty."""
    return (
        f"CASE WHEN {column_expr} IS NOT NULL "
        f"AND jsonb_typeof({column_expr}::jsonb) = 'array' "
        f"AND jsonb_array_length({column_expr}::jsonb) > 0 "
        "THEN ("
        "SELECT telecom.value->>'value' "
        f"FROM jsonb_array_elements({column_expr}::jsonb) AS telecom(value) "
        f"WHERE telecom.value->>'system' = '{system}' "
        "AND NULLIF(TRIM(telecom.value->>'value'), '') IS NOT NULL "
        "LIMIT 1"
        ") END"
    )


def build_location_partition_insert_sql(
    context_by_name: dict[str, str],
    *,
    partition_table_ref: str,
    partition_count: int,
    ctid_predicate: str,
    has_source_filter: bool,
    has_location_key_table: bool,
) -> str:
    """Build one Stage 0 ctid-bounded INSERT partitioning active Location rows by (source_id, resource_id)."""
    ctid_clause = f"\n   AND {ctid_predicate}" if ctid_predicate else ""
    source_scope = "\n   AND loc.source_id = ANY(CAST(:source_ids AS varchar[]))" if has_source_filter else ""
    loc_xmin_expr = (
        f"CASE WHEN loc.address_key ~* '{context_by_name['uuid_re']}' THEN ''::text ELSE loc.xmin::text END"
        if has_location_key_table
        else "''::text"
    )
    return _LOCATION_PARTITION_INSERT_SQL_TEMPLATE.format(
        **context_by_name,
        partition_table_ref=partition_table_ref,
        loc_part_expr=location_hash_part_expr("loc.source_id", "loc.resource_id", partition_count),
        loc_xmin_expr=loc_xmin_expr,
        ctid_clause=ctid_clause,
        source_scope=source_scope,
    )


def build_key_partition_insert_sql(
    context_by_name: dict[str, str],
    *,
    partition_table_ref: str,
    partition_count: int,
    ctid_predicate: str,
    has_source_filter: bool,
) -> str:
    """Build one Stage 0 ctid-bounded INSERT partitioning staged location keys by (source_id, resource_id)."""
    ctid_clause = f"\n   AND {ctid_predicate}" if ctid_predicate else ""
    source_scope = "\n   AND keyed.source_id = ANY(CAST(:source_ids AS varchar[]))" if has_source_filter else ""
    return _KEY_PARTITION_INSERT_SQL_TEMPLATE.format(
        **context_by_name,
        partition_table_ref=partition_table_ref,
        loc_part_expr=location_hash_part_expr("keyed.source_id", "keyed.resource_id", partition_count),
        ctid_clause=ctid_clause,
        source_scope=source_scope,
    )


def build_selective_location_insert_sql(
    context_by_name: dict[str, str],
    *,
    part_id: int,
    role_child_ref: str,
    loc_child_ref: str,
    has_location_key_table: bool,
) -> str:
    """Build one selective Stage 0 INSERT staging only mapped Locations for one partition."""
    loc_xmin_expr = (
        f"CASE WHEN loc.address_key ~* '{context_by_name['uuid_re']}' THEN ''::text ELSE loc.xmin::text END"
        if has_location_key_table
        else "''::text"
    )
    return _SELECTIVE_LOCATION_INSERT_SQL_TEMPLATE.format(
        **context_by_name,
        part_id=part_id,
        role_child_ref=role_child_ref,
        loc_child_ref=loc_child_ref,
        loc_xmin_expr=loc_xmin_expr,
    )


def build_selective_key_insert_sql(
    context_by_name: dict[str, str],
    *,
    part_id: int,
    role_child_ref: str,
    keyed_child_ref: str,
) -> str:
    """Build one selective Stage 0 INSERT staging only mapped location keys for one partition."""
    return _SELECTIVE_KEY_INSERT_SQL_TEMPLATE.format(
        **context_by_name,
        part_id=part_id,
        role_child_ref=role_child_ref,
        keyed_child_ref=keyed_child_ref,
    )


def build_stage1_insert_sql(
    context_by_name: dict[str, str],
    *,
    partition_table_ref: str,
    partition_count: int,
    ctid_predicate: str,
) -> str:
    """Build one bounded Stage 1 map+pre-collapse INSERT partitioned by (source_id, loc_res_id)."""
    ctid_clause = f"\n       AND {ctid_predicate}" if ctid_predicate else ""
    member_id_expr = (
        "('provider_directory_fhir:practitioner_role:' || role.source_id || ':' || "
        "role.resource_id || ':' || lref.loc_res_id)"
    )
    return _STAGE1_INSERT_SQL_TEMPLATE.format(
        **context_by_name,
        partition_table_ref=partition_table_ref,
        loc_part_expr=location_hash_part_expr("source_id", "loc_res_id", partition_count),
        ctid_clause=ctid_clause,
        role_phone_expr=telecom_lookup_sql("role.telecom", "phone"),
        role_fax_expr=telecom_lookup_sql("role.telecom", "fax"),
        prac_phone_expr=telecom_lookup_sql("practitioner.telecom", "phone"),
        prac_fax_expr=telecom_lookup_sql("practitioner.telecom", "fax"),
        member_id_expr=member_id_expr,
    )


def build_stage2a_join_sql(
    fhir: Any,
    context_by_name: dict[str, str],
    *,
    role_child_ref: str,
    loc_child_ref: str,
    keyed_child_ref: str | None,
    final_parent_ref: str,
    final_partition_count: int,
) -> str:
    """Build one Stage 2A partition-local Hash Join routing joined rows by address_key partition."""
    role_contact_sql = fhir._contact_pair_sql_context(
        "role", "part_row.role_phone", "part_row.role_fax", "loc.country_code"
    )
    prac_contact_sql = fhir._contact_pair_sql_context(
        "practitioner", "part_row.prac_phone", "part_row.prac_fax", "loc.country_code"
    )
    render_by_name = {
        **context_by_name,
        **role_contact_sql,
        **prac_contact_sql,
        "role_child_ref": role_child_ref,
        "loc_child_ref": loc_child_ref,
        "keyed_child_ref": keyed_child_ref or _EMPTY_KEYED_PARTITION_SQL,
        "final_parent_ref": final_parent_ref,
        "final_part_expr": address_key_hash_part_expr("loc.address_key", final_partition_count),
    }
    return _STAGE2A_JOIN_SQL_TEMPLATE.format(**render_by_name)


def build_stage2_select_sql(
    fhir: Any,
    context_by_name: dict[str, str],
    *,
    child_partition_ref: str,
    bind_published_at: bool = False,
) -> str:
    """Build the Stage 2B final collapse SELECT for one address_key hash partition."""
    del fhir, context_by_name
    remaining_columns = [
        col
        for col in overlay_collapse.OVERLAY_CONTENT_KEY_COLUMNS
        if col not in _FINAL_CONSTANT_KEY_COLUMNS and col not in _FINAL_LEADING_GROUP_COLUMNS
    ]
    ordered_columns = (*_FINAL_LEADING_GROUP_COLUMNS, *remaining_columns, "singleton_guard")
    group_by_columns = ", ".join(f"loc_joined.{col}" for col in ordered_columns)
    published_at_expr = "CAST(:published_at AS timestamp without time zone)" if bind_published_at else "now()"
    return _STAGE2B_SELECT_SQL_TEMPLATE.format(
        final_child_ref=child_partition_ref,
        group_by_columns=group_by_columns,
        member_column=overlay_collapse.OVERLAY_MEMBER_COLUMN,
        published_at_expr=published_at_expr,
    )
