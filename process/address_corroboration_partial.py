# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Prepare bounded payer evidence on the partial refresh's existing writer."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import replace
from functools import partial
from uuid import uuid4

from process import address_corroboration_scoring as scoring
from process import entity_address_candidate_preparation as candidate
from process import entity_address_ordinary_preparation as ordinary
from process import entity_address_preparation_admission as admission
from process import entity_address_rows_native as rows
from process import provider_directory_generic_source_policy as source_policy
from process.provider_directory_projection_stage import _copy_driver
from process.uhc_flex_practitioner_async_safety import drain_operation

_PAGE_ROWS = 2048
_FIELD_LIMIT = 1024
logger = logging.getLogger(__name__)


def _can_prepare(database, config):
    """Leave admitted, bound, full and source-only work on its existing path."""
    return (
        config.affected_group_table
        and admission._ADMISSION.get() is None
        and ordinary.current() is None
        and candidate.current() is None
        and not candidate.has_source_query()
        and source_policy._FACTORY.get() is None
        and source_policy._PUBLISHER.get() is None
        and all(
            callable(getattr(database, key, None)) for key in ("transaction", "_transaction_binding", "_reader_binding")
        )
        and database._transaction_binding() is None
        and database._reader_binding() is None
    )


def _is_v2_prepare(prepare) -> bool:
    return getattr(prepare, "__name__", "") == "prepare_payer_evidence_v2"


def phase_options(callbacks, schema, table, config, source):
    """Use the ordinary SQL loader when the native page contract is unavailable."""
    if not _can_prepare(callbacks.database, config):
        return {}
    if not callbacks.is_env_enabled("HLTHPRT_ENTITY_ADDRESS_UNIFIED_PAYER_CORROBORATION_RUST", True):
        return {}
    if callbacks.database is not admission._native().db:
        return {}
    native_mod = rows.native_preparation_module()
    prepare_v2 = getattr(native_mod, "prepare_payer_evidence_v2", None)
    prepare_v1 = getattr(native_mod, "prepare_payer_evidence_v1", None)
    has_addr_expr = bool(getattr(source, "address_key_expr", None))
    if callable(prepare_v2) and has_addr_expr:
        prepare = prepare_v2
    elif callable(prepare_v1):
        prepare = prepare_v1
        if source is not None and has_addr_expr:
            source = replace(source, address_key_expr=None)
    else:
        return {}
    return {"execute": partial(_execute, source, schema, table, config, prepare)}


def _observation_sql(source):
    # Bound every variable field before it enters the cursor. One extra character
    # tells the consumer to fall back for the entire channel, without truncation.
    alias = source.alias
    addr_expr = getattr(source, "address_key_expr", None)
    address_fields = (f"({addr_expr})::text",) if addr_expr else ()
    fields = (
        f"UPPER({alias}.first_line)",
        f"{alias}.postal_code",
        f"({source.fallback})::text",
        *address_fields,
        *source.parent_fields,
    )
    bounded = ",".join(f"LEFT(({field})::text, {_FIELD_LIMIT + 1})" for field in fields)
    return f"""{source.ctes}
        SELECT {alias}.npi::bigint, {bounded}
          FROM {source.relations}
         WHERE {alias}.npi IS NOT NULL{source.filters}"""


def _parent_sql():
    # Resolve each distinct description once per page. Retain SQL's case,
    # whitespace, host and token truncation rules, even for non-ASCII names.
    parent = scoring.payer_parent_key_sql("p.org", "p.api", "p.grp")
    return f"""SELECT {parent} FROM unnest($1::text[], $2::text[], $3::text[])
        WITH ORDINALITY AS p(org, api, grp, ord) ORDER BY p.ord"""


async def _copy_page(driver, name, prepare, page, parent_query, *, has_address_key: bool = False):
    pairs, descriptions, filtered, duplicates = await drain_operation(
        asyncio.to_thread(prepare, [tuple(row) for row in page]), preserve_cancellation=True
    )
    if filtered < 0 or duplicates < 0 or len(pairs) + filtered + duplicates != len(page):
        raise RuntimeError("partial payer observation accounting differs")
    if not pairs:
        return 0
    parents = await parent_query.fetch(*zip(*descriptions, strict=True))
    if len(parents) != len(descriptions) or any(not 0 <= entry[2] < len(parents) for entry in pairs):
        raise RuntimeError("partial payer parent mapping differs")
    if has_address_key:
        records = ((npi, building, parents[slot][0], addr_key) for npi, building, slot, addr_key in pairs)
    else:
        records = ((npi, building, parents[slot][0]) for npi, building, slot in pairs)
    copied = await driver.copy_records_to_table(name, schema_name="pg_temp", records=records)
    if copied != f"COPY {len(pairs)}":
        raise RuntimeError("partial payer COPY accounting differs")
    return len(pairs)


async def _stage_channel(driver, name, source, prepare) -> int | None:
    """Return staged rows, including zero, or None to replay an oversized channel in SQL."""
    if driver.is_in_transaction() is not True:
        raise RuntimeError("partial payer COPY requires its executing transaction")
    has_address_key = _is_v2_prepare(prepare) and bool(getattr(source, "address_key_expr", None))
    addr_col = ", address_key uuid" if has_address_key else ""
    await driver.execute(f"""CREATE TEMP TABLE {name} (
        npi bigint NOT NULL, building_key text NOT NULL, parent_key text NOT NULL{addr_col}
    ) ON COMMIT DROP""")
    cursor = await driver.cursor(_observation_sql(source))
    # This expression exceeds the driver's default statement cache limit.
    parent_query = await driver.prepare(_parent_sql())
    count = 0
    while page := await cursor.fetch(_PAGE_ROWS):
        if any(value and len(value) > _FIELD_LIMIT for row in page for value in row[1:]):
            logger.info(
                "Partial payer channel %s using SQL after oversized input at %d staged rows", source.channel, count
            )
            return None
        count += await _copy_page(driver, name, prepare, page, parent_query, has_address_key=has_address_key)
    if await driver.fetchval(f"SELECT count(*) FROM pg_temp.{name}") != count:
        raise RuntimeError("partial payer stage count differs")
    await driver.execute(f"ANALYZE pg_temp.{name}")
    size = await driver.fetchval(f"SELECT pg_table_size('pg_temp.{name}'::regclass)")
    logger.info("Partial payer channel %s staged %d rows with Rust in %d bytes", source.channel, count, size)
    return count


async def _execute(source, schema, table, config, prepare, fallback):
    """Only insert globally distinct, alias-resolved pairs after the whole channel is ready."""
    name = "payer_page_" + uuid4().hex
    has_address_key = _is_v2_prepare(prepare) and bool(getattr(source, "address_key_expr", None))
    async with admission.native_transaction() as session:
        await admission._native()._apply_entity_address_transaction_settings()
        driver = await _copy_driver(session)
        staged = await _stage_channel(driver, name, source, prepare)
        if staged is not None:
            statement = scoring.insert_payer_observations_sql(
                schema, table, config, source, prepared=name, has_prepared_address_key=has_address_key
            )
            return await admission.tuned_status(statement)
    return await admission.tuned_status(fallback)
