# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Post-load SQL enrichment, archive resolution, and secondary index builders for NPI."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

from db.models import NPIData, NPIDataOtherIdentifier, NPIDataTaxonomy
from process.ext.address_format import ADDRESS_FORMAT_FUNCTION
from process.importers.npi.compat import npi_facade
from process.importers.npi.constants import (
    NPIPrerequisiteError,
    _npi_input_relation,
    _npi_staging_model,
)
from process.importers.npi.staging_rows import _is_address_key_mismatch_error


def _do_business_as_update_sql(
    db_schema: str,
    target_table: str,
    source_table: str,
) -> str:
    """Return the set-based business-name enrichment statement."""
    return f"""
        WITH sub AS (
            SELECT
                npi,
                ARRAY_AGG(DISTINCT other_provider_identifier ORDER BY other_provider_identifier) AS names,
                STRING_AGG(DISTINCT other_provider_identifier, ' ' ORDER BY other_provider_identifier) AS search_text
            FROM {db_schema}.{source_table}
            WHERE other_provider_identifier_type_code = '3'
              AND NULLIF(other_provider_identifier, '') IS NOT NULL
            GROUP BY npi
        ),
        updated AS (
            UPDATE {db_schema}.{target_table} AS n
            SET
                do_business_as = sub.names,
                do_business_as_text = COALESCE(sub.search_text, '')
            FROM sub
            WHERE n.npi = sub.npi
              AND (
                    n.do_business_as IS DISTINCT FROM sub.names
                 OR COALESCE(n.do_business_as_text, '') IS DISTINCT FROM COALESCE(sub.search_text, '')
              )
            RETURNING 1
        )
        SELECT count(*) FROM updated;
    """


def _do_business_as_clear_sql(
    db_schema: str,
    target_table: str,
    source_table: str,
) -> str:
    """Return the statement that clears business names absent from the source."""
    return f"""
        WITH cleared AS (
            UPDATE {db_schema}.{target_table} AS n
            SET
                do_business_as = ARRAY[]::varchar[],
                do_business_as_text = ''
            WHERE (
                    COALESCE(array_length(n.do_business_as, 1), 0) > 0
                 OR COALESCE(n.do_business_as_text, '') <> ''
            )
              AND NOT EXISTS (
                    SELECT 1
                    FROM {db_schema}.{source_table} AS s
                    WHERE s.npi = n.npi
                      AND s.other_provider_identifier_type_code = '3'
                      AND NULLIF(s.other_provider_identifier, '') IS NOT NULL
              )
            RETURNING 1
        )
        SELECT count(*) FROM cleared;
    """


async def refresh_do_business_as(
    target_table: str | None = None,
    source_table: str | None = None,
    test_mode: bool | None = None,
) -> tuple[int, int] | None:
    """Populate NPI business names from other identifier entries."""
    facade = npi_facade()
    await facade.ensure_database(bool(test_mode))
    db_schema = facade._runtime_db_schema()
    target_table_name = target_table or NPIData.__tablename__
    source_table_name = source_table or NPIDataOtherIdentifier.__tablename__
    if not await facade.db.scalar(f"SELECT to_regclass('{db_schema}.{source_table_name}');"):
        print(f"Skipping do_business_as refresh: source table {db_schema}.{source_table_name} does not exist.")
        return None

    updated = int(
        await facade.db.scalar(
            _do_business_as_update_sql(
                db_schema,
                target_table_name,
                source_table_name,
            )
        )
        or 0
    )
    cleared = int(
        await facade.db.scalar(
            _do_business_as_clear_sql(
                db_schema,
                target_table_name,
                source_table_name,
            )
        )
        or 0
    )
    print(f"do_business_as refresh complete: updated={updated}, cleared={cleared}")
    return updated, cleared


async def refresh_taxonomy_arrays(
    *,
    address_table: str,
    taxonomy_table: str,
    schema: str,
) -> int:
    """Refresh denormalized taxonomy integer arrays on NPI addresses."""
    nucc_relation = _npi_input_relation("nucc_taxonomy", schema)
    update_sql = f"""
        WITH sub AS (
            SELECT
                tax.npi,
                ARRAY_AGG(DISTINCT nucc.int_code ORDER BY nucc.int_code)::int[] AS res
            FROM {schema}.{taxonomy_table} AS tax
            INNER JOIN {nucc_relation} AS nucc
                ON tax.healthcare_provider_taxonomy_code = nucc.code
            WHERE nucc.int_code IS NOT NULL
            GROUP BY tax.npi
        ),
        updated AS (
            UPDATE {schema}.{address_table} AS addr
            SET taxonomy_array = sub.res
            FROM sub
            WHERE addr.npi = sub.npi
              AND addr.taxonomy_array IS DISTINCT FROM sub.res
            RETURNING 1
        )
        SELECT count(*) FROM updated;
    """
    updated = int(await npi_facade().db.scalar(update_sql) or 0)
    print(f"taxonomy_array refresh complete: updated={updated}")
    return updated


async def refresh_npi_search_taxonomy_codes(
    *,
    npi_table: str,
    taxonomy_table: str,
    schema: str,
) -> int:
    """Project exact taxonomy-code sets onto staged provider rows."""
    updated = int(
        await npi_facade().db.scalar(
            f"""
            WITH projection AS (
                SELECT tax.npi,
                       ARRAY_AGG(
                           DISTINCT tax.healthcare_provider_taxonomy_code
                           ORDER BY tax.healthcare_provider_taxonomy_code
                       )::varchar[] AS codes
                  FROM {schema}.{taxonomy_table} AS tax
                 WHERE tax.healthcare_provider_taxonomy_code IS NOT NULL
                 GROUP BY tax.npi
            ), updated AS (
                UPDATE {schema}.{npi_table} AS provider
                   SET search_taxonomy_codes = projection.codes
                  FROM projection
                 WHERE provider.npi = projection.npi
                   AND provider.search_taxonomy_codes IS DISTINCT FROM projection.codes
                RETURNING 1
            )
            SELECT count(*) FROM updated;
            """
        )
        or 0
    )
    print(f"NPI search taxonomy projection complete: updated={updated}")
    return updated


async def validate_npi_search_taxonomy_projection(
    *,
    npi_table: str,
    taxonomy_table: str,
    schema: str,
    connection: Any = None,
) -> None:
    """Reject a staged provider/taxonomy projection mismatch before publish."""
    validation_sql = f"""
        SELECT EXISTS (
            SELECT 1
              FROM {schema}.{npi_table} AS provider
              FULL OUTER JOIN (
                  SELECT tax.npi,
                         ARRAY_AGG(
                             DISTINCT tax.healthcare_provider_taxonomy_code
                             ORDER BY tax.healthcare_provider_taxonomy_code
                         )::varchar[] AS codes
                    FROM {schema}.{taxonomy_table} AS tax
                   WHERE tax.healthcare_provider_taxonomy_code IS NOT NULL
                   GROUP BY tax.npi
              ) AS projection USING (npi)
             WHERE provider.npi IS NULL
                OR provider.search_taxonomy_codes IS DISTINCT FROM
                   COALESCE(projection.codes, ARRAY[]::varchar[])
             LIMIT 1
        );
        """
    has_mismatch = (
        await connection.fetchval(validation_sql)
        if connection is not None
        else await npi_facade().db.scalar(validation_sql)
    )
    if has_mismatch:
        raise NPIPrerequisiteError("NPI search taxonomy projection is invalid")


async def _resolve_npi_archive_once(
    staging_table: str,
    field_map: dict[str, str],
    schema: str,
    cancel_check: Any,
) -> Any:
    """Resolve the staged NPI addresses through the canonical archive."""
    return await npi_facade().resolve_into_archive(
        staging_table,
        field_map,
        source_bit=1,
        priority=0,
        schema=schema,
        cancel_check=cancel_check,
    )


async def resolve_npi_address_archive(
    *,
    staging_table: str,
    field_map: dict[str, str],
    schema: str,
    cancel_check: Any,
) -> Any:
    """Stamp and resolve NPI staging addresses into the canonical archive."""
    facade = npi_facade()
    missing_key_rows = int(
        await facade.db.scalar(f"SELECT count(*) FROM {schema}.{staging_table} WHERE address_key IS NULL;") or 0
    )
    if missing_key_rows:
        configured_shards = facade.DEFAULT_ADDRESS_CANON_NPI_SHARDS
        stamp_shards = 1 if missing_key_rows < 1_000_000 else configured_shards
        print(
            "NPI canonical address keys missing after load: "
            f"{missing_key_rows}; stamping missing keys only with {stamp_shards} shard(s)"
        )
        await facade.stamp_address_keys(
            staging_table,
            field_map,
            schema=schema,
            shards=stamp_shards,
            cancel_check=cancel_check,
            update_existing=False,
            honor_env_override=stamp_shards != 1,
        )
    else:
        print("NPI canonical address keys were populated during load; skipping SQL restamp")
    try:
        stats = await _resolve_npi_archive_once(staging_table, field_map, schema, cancel_check)
    except RuntimeError as exc:
        if not _is_address_key_mismatch_error(exc):
            raise
        print("NPI canonical address key mismatch detected; repairing staged keys with SQL canonical stamp")
        repaired = await facade.stamp_address_keys(
            staging_table,
            field_map,
            schema=schema,
            shards=facade.DEFAULT_ADDRESS_CANON_NPI_SHARDS,
            cancel_check=cancel_check,
            update_existing=True,
        )
        print(f"NPI canonical address SQL repair complete: updated={repaired}")
        stats = await _resolve_npi_archive_once(staging_table, field_map, schema, cancel_check)
    print(f"NPI canonical address resolve complete: {stats}")
    return stats


async def _is_phone_staffing_ready(
    target_table: str,
    address_table: str,
    schema: str,
) -> bool:
    """Validate the tables required by phone staffing materialization."""
    facade = npi_facade()
    if not await facade.db.scalar(f"SELECT to_regclass('{schema}.{target_table}');"):
        print(f"Skipping phone staffing materialization for {schema}.{target_table}: target staging table is missing.")
        return False
    if not await facade.db.scalar(f"SELECT to_regclass('{schema}.{address_table}');"):
        print(
            f"Skipping phone staffing materialization for {schema}.{target_table}: "
            f"address staging table {schema}.{address_table} is missing."
        )
        return False
    if not await facade._npi_has_input_table("nucc_taxonomy", schema):
        raise NPIPrerequisiteError(
            f"Cannot materialize {schema}.{target_table}: {schema}.nucc_taxonomy is missing. "
            "Run the NUCC importer before NPI."
        )
    nucc_relation = _npi_input_relation("nucc_taxonomy", schema)
    pharmacist_rows = int(
        await facade.db.scalar(
            f"""
            SELECT count(*)
             FROM {nucc_relation}
             WHERE lower(classification) = 'pharmacist'
               AND int_code IS NOT NULL;
            """
        )
        or 0
    )
    if pharmacist_rows <= 0:
        raise NPIPrerequisiteError(
            f"Cannot materialize {schema}.{target_table}: {schema}.nucc_taxonomy has no "
            "Pharmacist rows with int_code. Run the NUCC importer before NPI."
        )
    return True


async def rebuild_phone_staffing_table(
    *,
    target_table: str,
    address_table: str,
    schema: str,
) -> None:
    """Rebuild the phone-level provider staffing materialization."""
    if not await _is_phone_staffing_ready(target_table, address_table, schema):
        return
    facade = npi_facade()
    nucc_relation = _npi_input_relation("nucc_taxonomy", schema)
    print(f"Materializing phone staffing table {schema}.{target_table} from {schema}.{address_table}...")
    await facade.db.status(f"TRUNCATE TABLE {schema}.{target_table};")
    await facade.db.status(
        f"""
        INSERT INTO {schema}.{target_table} (
            state_name,
            telephone_number,
            pharmacist_count,
            updated_at
        )
        WITH pharmacist_taxonomy AS (
            SELECT ARRAY_AGG(int_code) AS codes
            FROM {nucc_relation}
            WHERE lower(classification) = 'pharmacist'
        )
        SELECT
            a.state_name,
            REGEXP_REPLACE(a.telephone_number, '[^0-9]', '', 'g') AS telephone_number,
            COUNT(DISTINCT a.npi)::int AS pharmacist_count,
            now()::timestamp AS updated_at
        FROM {schema}.{address_table} AS a
        CROSS JOIN pharmacist_taxonomy AS pt
        WHERE a.type = 'primary'
          AND a.state_name IS NOT NULL
          AND a.state_name <> ''
          AND a.telephone_number IS NOT NULL
          AND a.telephone_number <> ''
          AND a.taxonomy_array && pt.codes
        GROUP BY a.state_name, REGEXP_REPLACE(a.telephone_number, '[^0-9]', '', 'g');
        """
    )


async def _has_schema_table(db_schema: str, table_name: str) -> bool:
    return bool(await npi_facade().db.scalar(f"SELECT to_regclass('{db_schema}.{table_name}');"))


async def _has_schema_column(db_schema: str, table_name: str, column_name: str) -> bool:
    return bool(
        await npi_facade().db.scalar(
            f"""
        SELECT EXISTS (
            SELECT 1
              FROM information_schema.columns
             WHERE table_schema = '{db_schema}'
               AND table_name = '{table_name}'
               AND column_name = '{column_name}'
        );
        """
        )
    )


async def _update_address_geo_from_archive(
    db_schema: str,
    staged_address_model: Any,
    archive_source: str,
    use_canonical_archive: bool,
) -> None:
    facade = npi_facade()
    archive_relation = _npi_input_relation(archive_source, db_schema)
    formatted_address_sql = (
        f"{db_schema}.{ADDRESS_FORMAT_FUNCTION}("
        "a.first_line, a.second_line, a.city_name, a.state_name, "
        "a.postal_code, a.country_code)"
    )
    if use_canonical_archive and await _has_schema_column(db_schema, archive_source, "address_key"):
        await facade.db.status(
            f"UPDATE {db_schema}.{staged_address_model.__tablename__} as a SET formatted_address = {formatted_address_sql}, "
            f"lat = b.lat, long = b.long, place_id = b.place_id "
            f"FROM {archive_relation} as b "
            f"WHERE a.address_key IS NOT NULL AND a.address_key = b.address_key"
            f" AND b.lat IS NOT NULL AND b.long IS NOT NULL"
        )
        if await _has_schema_table(db_schema, "address_checksum_map"):
            checksum_relation = _npi_input_relation("address_checksum_map", db_schema)
            await facade.db.status(
                f"UPDATE {db_schema}.{staged_address_model.__tablename__} as a SET formatted_address = {formatted_address_sql}, "
                f"lat = b.lat, long = b.long, place_id = b.place_id "
                f"FROM {checksum_relation} as m "
                f"JOIN {archive_relation} as b ON b.address_key = m.address_key "
                f"WHERE a.address_key IS NULL AND a.checksum = m.checksum"
                f" AND b.lat IS NOT NULL AND b.long IS NOT NULL"
            )
        return
    await facade.db.status(
        f"UPDATE {db_schema}.{staged_address_model.__tablename__} as a SET formatted_address = {formatted_address_sql}, "
        f"lat = b.lat, long = b.long, place_id = b.place_id "
        f"FROM {archive_relation} as b WHERE a.checksum = b.checksum"
    )


async def _enrich_address_taxonomy_stage(
    db_schema: str,
    import_date: str,
    staged_model: Any,
    timed_phase: Callable[[str, Awaitable[Any]], Awaitable[Any]],
) -> None:
    facade = npi_facade()
    npi_taxonomy_table = _npi_staging_model(NPIDataTaxonomy, import_date).__tablename__
    if await _has_schema_table(db_schema, npi_taxonomy_table) and await _has_schema_table(db_schema, "nucc_taxonomy"):
        print("Updating NUCC Taxonomy for NPI Addresses...")
        await timed_phase(
            "taxonomy_array_enrichment",
            facade.refresh_taxonomy_arrays(
                address_table=staged_model.__tablename__,
                taxonomy_table=npi_taxonomy_table,
                schema=db_schema,
            ),
        )
    else:
        print(
            f"Skipping NUCC taxonomy update: "
            f"required tables missing ({db_schema}.{npi_taxonomy_table} and/or {db_schema}.nucc_taxonomy)."
        )


async def _enrich_address_geo_stage(
    db_schema: str,
    staged_model: Any,
    timed_phase: Callable[[str, Awaitable[Any]], Awaitable[Any]],
) -> None:
    facade = npi_facade()
    preferred_archive = facade.archive_table_name()
    use_canonical_archive = bool(facade.DEFAULT_ADDRESS_ARCHIVE_CUTOVER)
    archive_source = (
        preferred_archive
        if use_canonical_archive and await _has_schema_table(db_schema, preferred_archive)
        else "address_archive"
    )
    if await _has_schema_table(db_schema, archive_source):
        print(f"Updating NPI Addresses Geo from Archive {archive_source}...")
        await timed_phase(
            "geocode_archive_enrichment",
            _update_address_geo_from_archive(db_schema, staged_model, archive_source, use_canonical_archive),
        )
    else:
        print(f"Skipping NPI geo update: no address archive table is available in {db_schema}.")


async def _enrich_address_network_stage(
    db_schema: str,
    staged_model: Any,
    timed_phase: Callable[[str, Awaitable[Any]], Awaitable[Any]],
) -> None:
    facade = npi_facade()
    if not await _has_schema_table(db_schema, "plan_npi_raw"):
        print(f"Skipping NPI plan-network update: source table {db_schema}.plan_npi_raw is missing.")
        return
    plan_relation = _npi_input_relation("plan_npi_raw", db_schema)
    print("Updating NPI Plan-Network Array from Plans Import Data...")
    await timed_phase(
        "plan_network_array_enrichment",
        facade.db.status(
            f"""UPDATE {db_schema}.{staged_model.__tablename__} as a
SET
    plans_network_array = n_list
FROM (
    SELECT
        npi,
        ARRAY_AGG(DISTINCT checksum_network) as n_list
    FROM {plan_relation}
    GROUP BY npi
) as b
WHERE
    a.npi = b.npi;"""
        ),
    )


async def _enrich_address_procedures_stage(
    db_schema: str,
    staged_model: Any,
    timed_phase: Callable[[str, Awaitable[Any]], Awaitable[Any]],
) -> None:
    facade = npi_facade()
    if not await _has_schema_table(db_schema, "pricing_provider_procedure"):
        print(f"Skipping NPI procedures_array update: source table {db_schema}.pricing_provider_procedure is missing.")
        return
    procedure_relation = _npi_input_relation("pricing_provider_procedure", db_schema)
    print("Updating NPI procedures_array from pricing provider procedures...")
    await timed_phase(
        "procedures_array_enrichment",
        facade.db.status(
            f"""UPDATE {db_schema}.{staged_model.__tablename__} AS a
SET
    procedures_array = b.codes
FROM (
    SELECT
        npi,
        ARRAY_AGG(DISTINCT procedure_code ORDER BY procedure_code) AS codes
    FROM {procedure_relation}
    GROUP BY npi
) AS b
WHERE
    a.npi = b.npi;"""
        ),
    )


async def _enrich_address_medications_stage(
    db_schema: str,
    staged_model: Any,
    timed_phase: Callable[[str, Awaitable[Any]], Awaitable[Any]],
) -> None:
    facade = npi_facade()
    if not await _has_schema_table(db_schema, "pricing_provider_prescription"):
        print(
            f"Skipping NPI medications_array update: source table {db_schema}.pricing_provider_prescription is missing."
        )
        return
    prescription_relation = _npi_input_relation("pricing_provider_prescription", db_schema)
    print("Updating NPI medications_array from pricing provider prescriptions...")
    await timed_phase(
        "medications_array_enrichment",
        facade.db.status(
            f"""UPDATE {db_schema}.{staged_model.__tablename__} AS a
SET
    medications_array = b.codes
FROM (
    SELECT
        npi,
        ARRAY_AGG(DISTINCT rx_code::INTEGER ORDER BY rx_code::INTEGER) AS codes
    FROM {prescription_relation}
    WHERE
        rx_code_system = 'HP_RX_CODE'
        AND rx_code ~ '^-?[0-9]+$'
    GROUP BY npi
) AS b
WHERE
    a.npi = b.npi;"""
        ),
    )


async def _enrich_npi_address_stage(
    db_schema: str,
    import_date: str,
    staged_model: Any,
    timed_phase: Callable[[str, Awaitable[Any]], Awaitable[Any]],
) -> None:
    await _enrich_address_taxonomy_stage(db_schema, import_date, staged_model, timed_phase)
    await _enrich_address_geo_stage(db_schema, staged_model, timed_phase)
    await _enrich_address_network_stage(db_schema, staged_model, timed_phase)
    await _enrich_address_procedures_stage(db_schema, staged_model, timed_phase)
    await _enrich_address_medications_stage(db_schema, staged_model, timed_phase)


async def _create_staged_additional_indexes(
    db_schema: str,
    model_cls: Any,
    staged_model: Any,
    has_postgis_fn: Callable[[], Awaitable[bool]],
    timed_phase: Callable[[str, Awaitable[Any]], Awaitable[Any]],
) -> None:
    """Create model-declared secondary indexes on a staged table."""
    if not hasattr(model_cls, "__my_additional_indexes__") or not model_cls.__my_additional_indexes__:
        return
    facade = npi_facade()
    for index in model_cls.__my_additional_indexes__:
        index_name = index.get("name", "_".join(index.get("index_elements")))
        if facade._index_requires_postgis(index) and not await has_postgis_fn():
            print(
                f"Skipping index {staged_model.__tablename__}_idx_{index_name}: "
                "requires PostGIS (geography + ST_MakePoint)."
            )
            continue
        using = f"USING {index['using']} " if index.get("using") else ""
        where_clause = f" WHERE {index['where']}" if index.get("where") else ""
        index_elements = [
            str(element)
            .replace("Geography(ST_MakePoint", "public.Geography(public.ST_MakePoint")
            .replace("geography(st_makepoint", "public.geography(public.st_makepoint")
            for element in index.get("index_elements")
        ]
        create_index_sql = (
            f"CREATE INDEX IF NOT EXISTS {staged_model.__tablename__}_idx_{index_name} "
            f"ON {db_schema}.{staged_model.__tablename__}  {using}"
            f"({', '.join(index_elements)}){where_clause};"
        )
        print(create_index_sql)
        await timed_phase(
            f"index_creation:{staged_model.__tablename__}:{index_name}",
            facade.db.status(create_index_sql),
        )
