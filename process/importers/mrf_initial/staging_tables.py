# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Staging table DDL, index helpers, batch writers, and MRF address summary SQL."""

from __future__ import annotations

import os
from typing import Any

from asyncpg import DuplicateTableError
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError, ProgrammingError

from db.models import (
    ImportHistory,
    MRFAddress,
    MRFAddressEvidence,
    PlanBenefitsMarketplace,
    db,
)
from process.ext.utils import get_import_schema, make_class, push_objects
from process.importers.mrf_initial.compat import initial_logger, initial_override
from process.importers.mrf_initial.constants import (
    _MRF_ADDRESS_SUMMARY_DEFERRED_INDEX_NAMES,
    _MRF_PUBLICATION_MODELS,
    _POSTGRES_SETTING_RE,
    DEFAULT_MRF_ADDRESS_SUMMARY_DEFER_SOURCE_INDEXES,
    _is_truthy,
    _postgres_setting_value,
)
from process.ptg_parts.copy_load import _copy_ignore_objects

_MRF_ADDRESS_INSERT_COLUMNS = (
    "npi",
    "type",
    "checksum",
    "first_line",
    "second_line",
    "city_name",
    "state_name",
    "postal_code",
    "country_code",
    "telephone_number",
    "fax_number",
    "phone_number",
    "phone_extension",
    "fax_number_digits",
    "fax_extension",
    "formatted_address",
    "date_added",
    "address_key",
)

_MRF_ADDRESS_SUMMARY_UPSERT_SQL = """
    INSERT INTO {db_schema}.{address_table} (
        npi,
        type,
        checksum,
        first_line,
        second_line,
        city_name,
        state_name,
        postal_code,
        country_code,
        telephone_number,
        fax_number,
        phone_number,
        phone_extension,
        fax_number_digits,
        fax_extension,
        formatted_address,
        date_added,
        address_key,
        address_sources,
        source_record_ids,
        source_import_ids,
        source_import_dates,
        source_issuer_ids,
        source_issuer_names,
        source_urls,
        source_count
    )
    SELECT
        npi,
        type,
        checksum,
        first_line,
        second_line,
        city_name,
        state_name,
        postal_code,
        country_code,
        telephone_number,
        fax_number,
        phone_number,
        phone_extension,
        fax_number_digits,
        fax_extension,
        formatted_address,
        date_added,
        address_key,
        COALESCE(address_sources, ARRAY[]::varchar[]) AS address_sources,
        COALESCE(source_record_ids, ARRAY[]::varchar[]) AS source_record_ids,
        COALESCE(source_import_ids, ARRAY[]::varchar[]) AS source_import_ids,
        COALESCE(source_import_dates, ARRAY[]::date[]) AS source_import_dates,
        COALESCE(source_issuer_ids, ARRAY[]::integer[]) AS source_issuer_ids,
        COALESCE(source_issuer_names, ARRAY[]::varchar[]) AS source_issuer_names,
        COALESCE(source_urls, ARRAY[]::varchar[]) AS source_urls,
        COALESCE(source_count, 0) AS source_count
      FROM (
            SELECT
                npi,
                type,
                checksum,
                MIN(first_line) FILTER (WHERE first_line IS NOT NULL AND first_line <> '') AS first_line,
                MIN(second_line) FILTER (WHERE second_line IS NOT NULL AND second_line <> '') AS second_line,
                MIN(city_name) FILTER (WHERE city_name IS NOT NULL AND city_name <> '') AS city_name,
                MIN(state_name) FILTER (WHERE state_name IS NOT NULL AND state_name <> '') AS state_name,
                MIN(postal_code) FILTER (WHERE postal_code IS NOT NULL AND postal_code <> '') AS postal_code,
                COALESCE(
                    MIN(country_code) FILTER (WHERE country_code IS NOT NULL AND country_code <> ''),
                    'US'
                ) AS country_code,
                MIN(telephone_number) FILTER (WHERE telephone_number IS NOT NULL AND telephone_number <> '') AS telephone_number,
                NULL::varchar AS fax_number,
                MIN(phone_number) FILTER (WHERE phone_number IS NOT NULL AND phone_number <> '') AS phone_number,
                MIN(phone_extension) FILTER (WHERE phone_extension IS NOT NULL AND phone_extension <> '') AS phone_extension,
                MIN(fax_number_digits) FILTER (WHERE fax_number_digits IS NOT NULL AND fax_number_digits <> '') AS fax_number_digits,
                MIN(fax_extension) FILTER (WHERE fax_extension IS NOT NULL AND fax_extension <> '') AS fax_extension,
                concat_ws(
                    ', ',
                    NULLIF(
                        concat_ws(
                            ' ',
                            MIN(first_line) FILTER (WHERE first_line IS NOT NULL AND first_line <> ''),
                            MIN(second_line) FILTER (WHERE second_line IS NOT NULL AND second_line <> '')
                        ),
                        ''
                    ),
                    NULLIF(
                        concat_ws(
                            ' ',
                            MIN(city_name) FILTER (WHERE city_name IS NOT NULL AND city_name <> ''),
                            MIN(state_name) FILTER (WHERE state_name IS NOT NULL AND state_name <> ''),
                            MIN(postal_code) FILTER (WHERE postal_code IS NOT NULL AND postal_code <> '')
                        ),
                        ''
                    )
                ) AS formatted_address,
                MIN(observed_at)::date AS date_added,
                MIN(address_key::text) FILTER (WHERE address_key IS NOT NULL)::uuid AS address_key,
                ARRAY_REMOVE(ARRAY_AGG(DISTINCT address_source ORDER BY address_source), NULL)::varchar[] AS address_sources,
                ARRAY_REMOVE(ARRAY_AGG(DISTINCT source_record_id ORDER BY source_record_id), NULL)::varchar[] AS source_record_ids,
                ARRAY_REMOVE(ARRAY_AGG(DISTINCT import_id ORDER BY import_id), NULL)::varchar[] AS source_import_ids,
                ARRAY_REMOVE(ARRAY_AGG(DISTINCT import_date ORDER BY import_date), NULL)::date[] AS source_import_dates,
                ARRAY_REMOVE(ARRAY_AGG(DISTINCT issuer_id ORDER BY issuer_id), NULL)::integer[] AS source_issuer_ids,
                ARRAY_REMOVE(ARRAY_AGG(DISTINCT issuer_name ORDER BY issuer_name), NULL)::varchar[] AS source_issuer_names,
                ARRAY_REMOVE(ARRAY_AGG(DISTINCT source_url ORDER BY source_url), NULL)::varchar[] AS source_urls,
                COUNT(DISTINCT evidence_checksum)::int AS source_count
            FROM {db_schema}.{evidence_table}
            GROUP BY npi, type, checksum
      ) AS src
    ON CONFLICT (npi, type, checksum) DO UPDATE
       SET first_line = EXCLUDED.first_line,
           second_line = EXCLUDED.second_line,
           city_name = EXCLUDED.city_name,
           state_name = EXCLUDED.state_name,
           postal_code = EXCLUDED.postal_code,
           country_code = EXCLUDED.country_code,
           telephone_number = EXCLUDED.telephone_number,
           fax_number = EXCLUDED.fax_number,
           phone_number = EXCLUDED.phone_number,
           phone_extension = EXCLUDED.phone_extension,
           fax_number_digits = EXCLUDED.fax_number_digits,
           fax_extension = EXCLUDED.fax_extension,
           formatted_address = EXCLUDED.formatted_address,
           date_added = EXCLUDED.date_added,
           address_key = COALESCE({address_table}.address_key, EXCLUDED.address_key),
           address_sources = EXCLUDED.address_sources,
           source_record_ids = EXCLUDED.source_record_ids,
           source_import_ids = EXCLUDED.source_import_ids,
           source_import_dates = EXCLUDED.source_import_dates,
           source_issuer_ids = EXCLUDED.source_issuer_ids,
           source_issuer_names = EXCLUDED.source_issuer_names,
           source_urls = EXCLUDED.source_urls,
           source_count = EXCLUDED.source_count;
"""


def _index_name(index: dict[str, Any]) -> str:
    elements: Any = index.get("index_elements")
    return index.get("name", "_".join(elements))


def _create_index_sql(table_name: str, index: dict[str, Any], db_schema: str) -> str:
    index_name = _index_name(index)
    using = f"USING {index.get('using')} " if index.get("using") else ""
    unique = "UNIQUE " if index.get("unique") else ""
    where = f" WHERE {index.get('where')}" if index.get("where") else ""
    elements: Any = index.get("index_elements")
    return (
        f"CREATE {unique}INDEX IF NOT EXISTS {table_name}_idx_{index_name} "
        f"ON {db_schema}.{table_name} {using}({', '.join(elements)}){where};"
    )


def _drop_index_sql(table_name: str, index: dict[str, Any], db_schema: str) -> str:
    return f"DROP INDEX IF EXISTS {db_schema}.{table_name}_idx_{_index_name(index)};"


def _mrf_address_summary_deferred_indexes(address_cls: Any) -> list[dict[str, Any]]:
    should_defer = initial_override(
        "DEFAULT_MRF_ADDRESS_SUMMARY_DEFER_SOURCE_INDEXES",
        DEFAULT_MRF_ADDRESS_SUMMARY_DEFER_SOURCE_INDEXES,
    )
    if not should_defer:
        return []
    os_mod = initial_override("os", os)
    if not _is_truthy(os_mod.getenv("HLTHPRT_MRF_ADDRESS_AGGREGATE_DURING_INGEST"), ("yes", "y", "true", "1")):
        return list(getattr(address_cls, "__my_initial_indexes__", []) or []) + list(
            getattr(address_cls, "__my_additional_indexes__", []) or []
        )
    return [
        index_spec
        for index_spec in getattr(address_cls, "__my_additional_indexes__", []) or []
        if _index_name(index_spec) in _MRF_ADDRESS_SUMMARY_DEFERRED_INDEX_NAMES
    ]


async def _create_named_indexes(
    stage_cls: Any,
    db_schema: str,
    names: set[str] | None = None,
) -> None:
    db_handle = initial_override("db", db)
    create_sql_fn = initial_override("_create_index_sql", _create_index_sql)
    for attr_name in ("__my_initial_indexes__", "__my_additional_indexes__"):
        for index_spec in getattr(stage_cls, attr_name, []) or []:
            if names is not None and _index_name(index_spec) not in names:
                continue
            await db_handle.status(create_sql_fn(stage_cls.__tablename__, index_spec, db_schema))


async def _ensure_staging_primary_index(stage_cls: Any, db_schema: str) -> None:
    """Give a fresh stage's constraint-backed primary index its stable publish name."""
    index_columns = list(getattr(stage_cls, "__my_index_elements__", []) or [])
    if not index_columns:
        return
    primary_columns = [column.name for column in stage_cls.__table__.primary_key.columns]
    if index_columns != primary_columns:
        raise RuntimeError(f"{stage_cls.__tablename__} conflict columns must match its primary key")
    db_handle = initial_override("db", db)
    await db_handle.status(
        f"ALTER INDEX {db_schema}.{stage_cls.__tablename__}_pkey RENAME TO {stage_cls.__tablename__}_idx_primary;"
    )


async def _push_mrf_address_rows(rows: list[dict[str, Any]], cls: Any) -> None:
    os_mod = initial_override("os", os)
    if not _is_truthy(os_mod.getenv("HLTHPRT_MRF_ADDRESS_AGGREGATE_DURING_INGEST"), ("yes", "y", "true", "1")):
        return
    # Address provenance arrays are rebuilt from mrf_address_evidence during
    # finalization, so duplicate aggregate address rows and early provenance
    # arrays do not need writes or GIN index maintenance during ingestion.
    insert_rows = [
        {column: address_row[column] for column in _MRF_ADDRESS_INSERT_COLUMNS if column in address_row}
        for address_row in rows
    ]
    push_fn = initial_override("push_objects", push_objects)
    await push_fn(insert_rows, cls, rewrite=False, use_copy=False)


async def _push_mrf_duplicate_tolerant_rows(rows: list[dict[str, Any]], cls: Any) -> None:
    if not rows:
        return
    os_mod = initial_override("os", os)
    push_fn = initial_override("push_objects", push_objects)
    if _is_truthy(os_mod.getenv("HLTHPRT_MRF_COPY_FIRST_DUPLICATE_TOLERANT_INSERTS"), ("yes", "y", "true", "1")):
        await push_fn(rows, cls)
        return
    copy_ignore_fn = initial_override("_copy_ignore_objects", _copy_ignore_objects)
    try:
        await copy_ignore_fn(rows, cls, bind_sqlalchemy_types=True)
    except NotImplementedError as exc:
        initial_logger().warning("MRF staged COPY fallback for %s: %s", cls.__tablename__, exc)
        await push_fn(rows, cls, rewrite=False, use_copy=False)


async def _refresh_mrf_address_summary(
    import_date: str,
    db_schema: str,
    *,
    rebuild_indexes: bool = True,
    statement_timeout: str | None = None,
) -> None:
    """Refresh the materialized MRF address summary for one import date."""
    make_class_fn = initial_override("make_class", make_class)
    address_cls = make_class_fn(MRFAddress, import_date, schema_override=db_schema)
    evidence_cls = make_class_fn(MRFAddressEvidence, import_date, schema_override=db_schema)
    deferred_fn = initial_override("_mrf_address_summary_deferred_indexes", _mrf_address_summary_deferred_indexes)
    deferred_indexes = deferred_fn(address_cls) if rebuild_indexes else []
    work_mem = _postgres_setting_value("HLTHPRT_MRF_ADDRESS_SUMMARY_WORK_MEM", "1GB")
    validated_timeout: str | None = None
    if statement_timeout is not None:
        cleaned_timeout = str(statement_timeout).strip()
        if not cleaned_timeout or not _POSTGRES_SETTING_RE.fullmatch(cleaned_timeout):
            raise ValueError("statement_timeout must be a PostgreSQL numeric setting, e.g. '512MB' or '60min'")
        validated_timeout = cleaned_timeout
    upsert_sql = _MRF_ADDRESS_SUMMARY_UPSERT_SQL.format(
        db_schema=db_schema,
        address_table=address_cls.__tablename__,
        evidence_table=evidence_cls.__tablename__,
    )
    db_handle = initial_override("db", db)
    create_sql_fn = initial_override("_create_index_sql", _create_index_sql)
    drop_sql_fn = initial_override("_drop_index_sql", _drop_index_sql)
    async with db_handle.transaction() as session:
        if session is None:
            raise RuntimeError("Database transaction yielded no session")
        await session.execute(text(f"SET LOCAL work_mem = '{work_mem}';"))
        if validated_timeout is not None:
            await session.execute(text(f"SET LOCAL statement_timeout = '{validated_timeout}';"))
        for index_spec in deferred_indexes:
            await session.execute(text(drop_sql_fn(address_cls.__tablename__, index_spec, db_schema)))
        await session.execute(text(f"ANALYZE {db_schema}.{evidence_cls.__tablename__};"))
        await session.execute(text(upsert_sql))
        for index_spec in deferred_indexes:
            await session.execute(text(create_sql_fn(address_cls.__tablename__, index_spec, db_schema)))
        if deferred_indexes:
            await session.execute(text(f"ANALYZE {db_schema}.{address_cls.__tablename__};"))


async def _prepare_import_tables(import_date: str, test_mode: bool) -> None:
    get_schema_fn = initial_override("get_import_schema", get_import_schema)
    db_schema = get_schema_fn("HLTHPRT_DB_SCHEMA", "mrf", test_mode)
    db_handle = initial_override("db", db)
    make_class_fn = initial_override("make_class", make_class)
    ensure_primary_fn = initial_override("_ensure_staging_primary_index", _ensure_staging_primary_index)
    create_indexes_fn = initial_override("_create_named_indexes", _create_named_indexes)
    publication_models = initial_override("_MRF_PUBLICATION_MODELS", _MRF_PUBLICATION_MODELS)

    await db_handle.create_table(ImportHistory.__table__, checkfirst=True)
    if hasattr(ImportHistory, "__my_index_elements__") and ImportHistory.__my_index_elements__:
        cols = ", ".join(ImportHistory.__my_index_elements__)
        try:
            await db_handle.status(
                "CREATE UNIQUE INDEX IF NOT EXISTS "
                + f"{ImportHistory.__tablename__}_idx_primary ON "
                + f"{db_schema}.{ImportHistory.__tablename__} ({cols});"
            )
        except IntegrityError:
            initial_logger().debug("Import-history primary index already has conflicting rows")

    for model_cls in publication_models:
        staging_cls = make_class_fn(model_cls, import_date, schema_override=db_schema)
        try:
            await db_handle.status("DROP TABLE IF EXISTS " + f"{db_schema}.{staging_cls.__tablename__};")
        except ProgrammingError:
            initial_logger().debug("Import staging table could not be dropped: %s", staging_cls.__tablename__)
        try:
            await db_handle.create_table(staging_cls.__table__, checkfirst=True)
        except ProgrammingError, DuplicateTableError, IntegrityError:
            initial_logger().debug("Import staging table already exists: %s", staging_cls.__tablename__)
        await ensure_primary_fn(staging_cls, db_schema)
        if model_cls is PlanBenefitsMarketplace:
            await create_indexes_fn(staging_cls, db_schema)

    print("Preparing done")
