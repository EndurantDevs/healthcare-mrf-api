# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Raw-stage archive enrichment and facility NPI inference SQL builders."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from process import address_corroboration_scoring as scoring
from process import addresses as address_sql
from process import entity_address_archive_fill as archive_fill
from process import entity_address_batch as address_batches
from process import entity_address_candidate_preparation as candidate_preparation
from process.addresses.compat import unified_module, unified_override
from process.addresses.constants import ALIAS_BASE_ADDRESS_VERSION_PREFIX, ARCHIVE_IDENTITY_VERSION
from process.addresses.normalization.sql_exprs import (
    address_key_expr,
    address_role_id_expr,
    location_key_expr,
    source_id_expr,
    source_mask_expr,
)
from process.addresses.pipeline.evidence_sql import evidence_group_hash_expr_for_alias
from process.addresses.runtime import hospital_facility_taxonomy_codes_sql, sql_literal
from process.ext import address_alias_sql


def available_archive_fields_sql() -> str:
    """Return archive columns selected by raw-stage enrichment."""
    return (
        "a.address_key AS archive_address_key, "
        "COALESCE(a.address_is_aliased, false) AS address_is_aliased, "
        "a.premise_key, "
        "'v' || COALESCE(a.identity_version, 2)::text AS archive_identity_version, "
        "COALESCE(a.precision, 'unknown') AS address_precision, "
        "a.zip5 AS archive_zip5, "
        "NULLIF(upper(left(a.state_code, 2)), '') AS archive_state_code, "
        "a.city_norm AS archive_city_norm, "
        "NULL::varchar AS archive_county_fips, "
        "a.lat::numeric AS archive_lat, "
        "a.long::numeric AS archive_long, "
        "a.place_id::varchar AS archive_place_id"
    )


def available_archive_enrichment_sql(
    db_schema: str,
    is_address_canon_available: bool = True,
    *,
    has_evidence_alias_match: bool | None = None,
) -> tuple[str, str]:
    """Return archive fields and the exact alias-aware lookup join."""
    address_key_fn = unified_override("_address_key_expr", address_key_expr)
    computed_address_key = address_key_fn(
        db_schema, is_address_canon_available, address_source="r.address_source", table_alias="r"
    )
    should_trust_source_key = archive_fill.is_stored_key_preferred()
    source_identity_key = address_batches.identity_sql(db_schema, "r") if is_address_canon_available else "NULL::text"
    computed_address_key = address_batches.key_sql(computed_address_key, "r.address_source", is_address_canon_available)
    archive_join = address_alias_sql.unified_archive_alias_join_sql(
        schema=db_schema,
        archive_table=candidate_preparation.table_name("address_archive_v2"),
        computed_address_key=computed_address_key,
        source_identity_key=source_identity_key,
        should_trust_source_key=should_trust_source_key,
        is_address_canon_available=is_address_canon_available,
        has_evidence_alias_match=has_evidence_alias_match,
    )
    return available_archive_fields_sql(), archive_join


def unavailable_archive_fields_sql() -> str:
    """Return archive-shaped NULL fields when the archive is unavailable."""
    return (
        "NULL::uuid AS archive_address_key, "
        "false AS address_is_aliased, "
        "NULL::uuid AS premise_key, "
        f"'{ARCHIVE_IDENTITY_VERSION}'::varchar AS archive_identity_version, "
        "CASE WHEN r.address_key IS NULL THEN 'unknown' ELSE 'street' END::varchar AS address_precision, "
        "NULL::varchar AS archive_zip5, "
        "NULL::varchar AS archive_state_code, "
        "NULL::varchar AS archive_city_norm, "
        "NULL::varchar AS archive_county_fips, "
        "NULL::numeric AS archive_lat, "
        "NULL::numeric AS archive_long, "
        "NULL::varchar AS archive_place_id"
    )


def enriched_raw_cte_sql(
    db_schema: str,
    raw_table: str,
    archive_fields: str,
    archive_join: str,
    checksum_where: str,
) -> str:
    """Build the archive-enriched raw-row CTE."""
    return f"""
    WITH enriched AS (
        SELECT
            r.ctid AS row_id,
            r.entity_type,
            r.entity_id,
            r.first_line,
            r.city_name,
            r.state_name,
            r.postal_code,
            r.country_code,
            r.address_key AS source_address_key,
            {archive_fields},
            {address_batches.raw_normalized_sql(unified_module())},
            {source_id_expr("r.address_source")}::smallint AS source_id,
            {source_mask_expr("r.address_source")}::bigint AS source_mask,
            {address_role_id_expr("r.type")}::smallint AS address_role_id
          FROM {db_schema}.{raw_table} r
          {address_batches.join_sql("r", checksum_shard=bool(checksum_where))}
          {archive_join}
         {checksum_where}
    ),"""


def enriched_raw_keyed_cte_sql(*, archive_available: bool) -> str:
    """Build normalized address keys and confidence fields."""
    return f"""
    keyed AS (
        SELECT
            row_id,
            native_fields,
            entity_type,
            entity_id,
            first_line,
            city_name,
            state_name,
            postal_code,
            country_code,
            {"archive_address_key" if archive_available else "source_address_key"} AS address_key,
            {"address_is_aliased" if archive_available else "false"} AS address_is_aliased,
            premise_key,
            archive_identity_version,
            address_precision,
            archive_lat,
            archive_long,
            archive_place_id,
            COALESCE(archive_zip5, source_zip5)::varchar AS zip5,
            COALESCE(archive_state_code, source_state_code)::varchar AS state_code,
            COALESCE(archive_city_norm, source_city_norm)::varchar AS city_norm,
            archive_county_fips::varchar AS county_fips,
            source_id,
            source_mask,
            CASE WHEN source_id IN (1, 2, 3, 4, 5, 6, 8, 9) THEN source_mask ELSE 0::bigint END AS address_source_mask,
            address_role_id,
            CASE WHEN source_id = 7 THEN 'ptg_overlay' ELSE 'base' END::varchar AS row_origin,
            CASE
                WHEN source_id = 7 THEN 4
                WHEN address_precision = 'city_zip' THEN 6
                WHEN source_id = 1 THEN 2
                WHEN source_id IN (2, 3, 4, 5, 6) THEN 1
                ELSE 0
            END::smallint AS location_confidence_id
          FROM enriched
    )"""


def enriched_raw_update_sql(
    db_schema: str,
    raw_table: str,
    evidence_shard_set: str,
    *,
    is_address_canon_available: bool = True,
) -> str:
    """Build the raw-stage update from enriched keyed rows."""
    base_version_sql = address_alias_sql.raw_base_address_version_sql(
        db_schema, ALIAS_BASE_ADDRESS_VERSION_PREFIX, is_address_canon_available=is_address_canon_available
    )

    return f"""
    UPDATE {db_schema}.{raw_table} r
       SET address_key = k.address_key,
           address_is_aliased = k.address_is_aliased,
           premise_key = k.premise_key,
           archive_identity_version = k.archive_identity_version,
           address_precision = k.address_precision,
           zip5 = k.zip5,
           state_code = k.state_code,
           city_norm = k.city_norm,
           county_fips = k.county_fips,
           source_id = k.source_id,
           source_mask = k.source_mask,
           address_source_mask = k.address_source_mask,
           address_role_id = k.address_role_id,
           location_confidence_id = k.location_confidence_id,
           lat = COALESCE(k.archive_lat, r.lat),
           long = COALESCE(k.archive_long, r.long),
           place_id = COALESCE(k.archive_place_id, r.place_id),
           row_origin = k.row_origin,
           ptg_source_array = CASE
               WHEN k.source_id = 7 AND COALESCE(CARDINALITY(r.ptg_source_array), 0) = 0
                   THEN ARRAY[r.address_source]::varchar[]
               ELSE r.ptg_source_array
           END,
{evidence_shard_set}           base_address_version = {base_version_sql},
           location_key = {
        location_key_expr(
            {
                "entity_type": "r.entity_type",
                "entity_id": "r.entity_id",
                "npi": "r.npi",
                "inferred_npi": "r.inferred_npi",
                "address_role_id": "k.address_role_id",
                "row_origin": "k.row_origin",
                "address_key": "k.address_key",
                "source_id": "k.source_id",
                "source_record_id": "r.source_record_id",
                "zip5": "k.zip5",
                "state_code": "k.state_code",
                "city_norm": "k.city_norm",
            }
        )
    }
      FROM keyed k
     WHERE r.ctid = k.row_id;
    """


def enrich_raw_stage_sql(
    db_schema: str,
    raw_table: str,
    *,
    archive_available: bool = True,
    is_address_canon_available: bool = True,
    has_evidence_alias_match: bool | None = None,
    checksum_min: int | None = None,
    checksum_max: int | None = None,
    evidence_shards: int | None = None,
) -> str:
    """Build SQL that enriches raw addresses with canonical archive evidence."""
    if archive_available:
        archive_fields, archive_join = available_archive_enrichment_sql(
            db_schema, is_address_canon_available, has_evidence_alias_match=has_evidence_alias_match
        )
    else:
        archive_fields = unavailable_archive_fields_sql()
        archive_join = ""
    checksum_where = ""
    if checksum_min is not None and checksum_max is not None:
        checksum_where = f"WHERE r.checksum >= {int(checksum_min)} AND r.checksum < {int(checksum_max)}"
    evidence_shard_set = ""
    if evidence_shards and int(evidence_shards) > 1:
        evidence_shard_set = (
            f"           evidence_shard = {evidence_group_hash_expr_for_alias('k', int(evidence_shards))},\n"
        )
    return "".join(
        (
            enriched_raw_cte_sql(
                db_schema,
                raw_table,
                archive_fields,
                archive_join,
                checksum_where,
            ),
            enriched_raw_keyed_cte_sql(archive_available=archive_available),
            enriched_raw_update_sql(
                db_schema, raw_table, evidence_shard_set, is_address_canon_available=is_address_canon_available
            ),
        )
    )


_ENRICHED_TRANSFORMED_COLS = frozenset({"address_key", "lat", "long", "place_id", "ptg_source_array"})
_ENRICHED_COMPUTED_COLS = frozenset(
    {
        "address_is_aliased",
        "premise_key",
        "archive_identity_version",
        "address_precision",
        "zip5",
        "state_code",
        "city_norm",
        "county_fips",
        "source_id",
        "source_mask",
        "address_source_mask",
        "address_role_id",
        "location_confidence_id",
        "row_origin",
        "base_address_version",
        "location_key",
    }
)


def _insert_shard_projection_sql(
    raw_columns: Sequence[str],
    *,
    db_schema: str,
    is_address_canon_available: bool,
    evidence_shards: int | None,
    alias_generation: int | None,
) -> str:
    """Build exact column-ordered SELECT list for append-only raw enrichment."""
    compute_evidence_shard = bool(evidence_shards and int(evidence_shards) > 1)
    if not is_address_canon_available:
        base_version_sql = "NULL::varchar"
    elif alias_generation is not None:
        base_version_sql = f"{sql_literal(f'{ALIAS_BASE_ADDRESS_VERSION_PREFIX}{int(alias_generation)}')}::varchar"
    else:
        base_version_sql = address_alias_sql.raw_base_address_version_sql(
            db_schema, ALIAS_BASE_ADDRESS_VERSION_PREFIX, is_address_canon_available=True
        )
    location_key_sql = location_key_expr(
        {
            "entity_type": "k.entity_type",
            "entity_id": "k.entity_id",
            "npi": "k.npi",
            "inferred_npi": "k.inferred_npi",
            "address_role_id": "k.address_role_id",
            "row_origin": "k.row_origin",
            "address_key": "k.address_key",
            "source_id": "k.source_id",
            "source_record_id": "k.source_record_id",
            "zip5": "k.zip5",
            "state_code": "k.state_code",
            "city_norm": "k.city_norm",
        }
    )
    overrides: dict[str, str] = {
        "base_address_version": f"{base_version_sql} AS base_address_version",
        "location_key": f"{location_key_sql} AS location_key",
    }
    if compute_evidence_shard:
        overrides["evidence_shard"] = (
            f"{evidence_group_hash_expr_for_alias('k', int(evidence_shards))} AS evidence_shard"
        )
    return ",\n        ".join(overrides.get(col, f'k."{col}"') for col in raw_columns)


@dataclass(frozen=True)
class RawEnrichShardSpec:
    """Parameters for building one append-only CTID-sharded raw enrichment INSERT."""

    db_schema: str
    raw_table: str
    target_table: str
    raw_columns: Sequence[str]
    archive_available: bool = True
    is_address_canon_available: bool = True
    has_evidence_alias_match: bool | None = None
    ctid_predicate: str | None = None
    evidence_shards: int | None = None
    alias_generation: int | None = None


def _insert_shard_enriched_cte_sql(
    spec: RawEnrichShardSpec,
    passthrough_cols: Sequence[str],
    archive_fields: str,
    archive_join: str,
) -> str:
    passthrough_from_raw = ",\n            ".join(f'r."{col}"' for col in passthrough_cols)
    where_sql = f"WHERE {spec.ctid_predicate}" if spec.ctid_predicate else ""
    return f"""
    WITH enriched AS (
        SELECT
            {passthrough_from_raw},
            r.address_key AS source_address_key,
            r.lat AS source_lat,
            r.long AS source_long,
            r.place_id AS source_place_id,
            r.ptg_source_array AS source_ptg_source_array,
            {archive_fields},
            {address_batches.raw_normalized_sql(unified_module())},
            {source_id_expr("r.address_source")}::smallint AS source_id,
            {source_mask_expr("r.address_source")}::bigint AS source_mask,
            {address_role_id_expr("r.type")}::smallint AS address_role_id
          FROM {spec.db_schema}.{spec.raw_table} AS r
          {address_batches.join_sql("r", checksum_shard=True)}
          {archive_join}
         {where_sql}
    ),"""


def _insert_shard_keyed_cte_sql(
    passthrough_cols: Sequence[str],
    *,
    archive_available: bool,
) -> str:
    passthrough_from_enriched = ",\n            ".join(f'"{col}"' for col in passthrough_cols)
    return f"""
    keyed AS (
        SELECT
            {passthrough_from_enriched},
            native_fields,
            {"archive_address_key" if archive_available else "source_address_key"} AS address_key,
            {"address_is_aliased" if archive_available else "false"} AS address_is_aliased,
            premise_key,
            archive_identity_version,
            address_precision,
            COALESCE(archive_lat, source_lat) AS lat,
            COALESCE(archive_long, source_long) AS long,
            COALESCE(archive_place_id, source_place_id) AS place_id,
            COALESCE(archive_zip5, source_zip5)::varchar AS zip5,
            COALESCE(archive_state_code, source_state_code)::varchar AS state_code,
            COALESCE(archive_city_norm, source_city_norm)::varchar AS city_norm,
            archive_county_fips::varchar AS county_fips,
            source_id,
            source_mask,
            CASE WHEN source_id IN (1, 2, 3, 4, 5, 6, 8, 9) THEN source_mask ELSE 0::bigint END AS address_source_mask,
            address_role_id,
            CASE WHEN source_id = 7 THEN 'ptg_overlay' ELSE 'base' END::varchar AS row_origin,
            CASE
                WHEN source_id = 7 THEN 4
                WHEN address_precision = 'city_zip' THEN 6
                WHEN source_id = 1 THEN 2
                WHEN source_id IN (2, 3, 4, 5, 6) THEN 1
                ELSE 0
            END::smallint AS location_confidence_id,
            CASE
                WHEN source_id = 7 AND COALESCE(CARDINALITY(source_ptg_source_array), 0) = 0
                    THEN ARRAY[address_source]::varchar[]
                ELSE source_ptg_source_array
            END AS ptg_source_array
          FROM enriched
    )"""


def enrich_raw_insert_shard_sql(spec: RawEnrichShardSpec) -> str:
    """Build single-pass append-only raw enrichment INSERT for one contiguous ctid range."""
    scoring._validate_identifier(spec.db_schema, "db_schema")
    scoring._validate_identifier(spec.raw_table, "raw_table")
    scoring._validate_identifier(spec.target_table, "target_table")
    for col in spec.raw_columns:
        scoring._validate_identifier(col, "column")
    if spec.archive_available:
        archive_fields, archive_join = available_archive_enrichment_sql(
            spec.db_schema,
            spec.is_address_canon_available,
            has_evidence_alias_match=spec.has_evidence_alias_match,
        )
    else:
        archive_fields = unavailable_archive_fields_sql()
        archive_join = ""
    skipped_raw_cols = _ENRICHED_TRANSFORMED_COLS | _ENRICHED_COMPUTED_COLS
    if spec.evidence_shards and int(spec.evidence_shards) > 1:
        skipped_raw_cols = skipped_raw_cols | {"evidence_shard"}
    passthrough_cols = [col for col in spec.raw_columns if col not in skipped_raw_cols]
    final_select = _insert_shard_projection_sql(
        spec.raw_columns,
        db_schema=spec.db_schema,
        is_address_canon_available=spec.is_address_canon_available,
        evidence_shards=spec.evidence_shards,
        alias_generation=spec.alias_generation,
    )
    enriched_cte = _insert_shard_enriched_cte_sql(spec, passthrough_cols, archive_fields, archive_join)
    keyed_cte = _insert_shard_keyed_cte_sql(passthrough_cols, archive_available=spec.archive_available)
    return f"{enriched_cte}{keyed_cte}\n    INSERT INTO {spec.db_schema}.{spec.target_table}\n    SELECT\n        {final_select}\n      FROM keyed AS k;\n"


def inference_sql(
    db_schema: str,
    stage_table: str,
    *,
    inference_options_by_name: Mapping[str, bool],
) -> str:
    """Build deterministic facility NPI inference SQL."""
    return address_sql.build_inference_sql(
        db_schema,
        stage_table,
        inference_options=inference_options_by_name,
        hospital_taxonomy_codes_sql=hospital_facility_taxonomy_codes_sql("                "),
    )
