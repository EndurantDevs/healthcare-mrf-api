# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Prepare bounded payer evidence on the partial refresh's existing writer."""

from __future__ import annotations

import asyncio
import logging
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


def _is_v3_prepare(prepare) -> bool:
    return getattr(prepare, "__name__", "") == "prepare_payer_evidence_v3"


def phase_options(callbacks, schema, table, config, source):
    """Use the ordinary V9 SQL loader unless the signature-aware V3 native contract is available."""
    if not _can_prepare(callbacks.database, config):
        return {}
    if not scoring.DEFAULT_PAYER_CORROBORATION_RUST_ENABLED:
        return {}
    if callbacks.database is not admission._native().db:
        return {}
    native_mod = rows.native_preparation_module()
    prepare_v3 = getattr(native_mod, "prepare_payer_evidence_v3", None)
    has_addr_expr = bool(getattr(source, "address_key_expr", None))
    if not (callable(prepare_v3) and has_addr_expr):
        return {}
    return {"execute": partial(_execute, source, schema, table, config, prepare_v3)}


def _observation_sql(source):
    # Bound every variable field before it enters the cursor. One extra character
    # tells the consumer to fall back for the entire channel, without truncation.
    alias = source.alias
    second_line_expr = getattr(source, "second_line_expr", None) or "NULL::text"
    addr_expr = getattr(source, "address_key_expr", None) or "NULL::uuid"
    first_party_expr = getattr(source, "first_party_expr", "false") or "false"
    fields = (
        f"{alias}.first_line",
        second_line_expr,
        f"{alias}.postal_code",
        f"({source.fallback})::text",
        f"({addr_expr})::text",
        *source.parent_fields,
    )
    bounded = ",".join(f"LEFT(({field})::text, {_FIELD_LIMIT + 1})" for field in fields)
    return f"""{source.ctes}
        SELECT {alias}.npi::bigint, {bounded}, COALESCE(({first_party_expr})::boolean, false)
          FROM {source.relations}
         WHERE {alias}.npi IS NOT NULL{source.filters}"""


def _parent_sql():
    # Resolve each distinct description once per page. Retain SQL's case,
    # whitespace, host and token truncation rules, even for non-ASCII names.
    parent = scoring.payer_parent_key_sql("p.org", "p.api", "p.grp")
    return f"""SELECT {parent} FROM unnest($1::text[], $2::text[], $3::text[])
        WITH ORDINALITY AS p(org, api, grp, ord) ORDER BY p.ord"""


async def _copy_partition_rows(driver, name, prepare, raw_rows, parent_query, *, is_first_party: bool) -> int:
    if not raw_rows:
        return 0
    pairs, descriptions, filtered, duplicates = await drain_operation(
        asyncio.to_thread(prepare, raw_rows), preserve_cancellation=True
    )
    if filtered < 0 or duplicates < 0 or len(pairs) + filtered + duplicates != len(raw_rows):
        raise RuntimeError("partial payer observation accounting differs")
    if not pairs:
        return 0
    parents = await parent_query.fetch(*zip(*descriptions, strict=True))
    if len(parents) != len(descriptions) or any(not 0 <= entry[3] < len(parents) for entry in pairs):
        raise RuntimeError("partial payer parent mapping differs")
    staged_records = (
        (npi, building, compat_sig, parents[slot][0], addr_key, is_first_party)
        for npi, building, compat_sig, slot, addr_key in pairs
    )
    copied = await driver.copy_records_to_table(name, schema_name="pg_temp", records=staged_records)
    if copied != f"COPY {len(pairs)}":
        raise RuntimeError("partial payer COPY accounting differs")
    return len(pairs)


async def _copy_page(driver, name, prepare, page, parent_query):
    regular_rows: list[tuple] = []
    first_party_rows: list[tuple] = []
    for raw_entry in page:
        if bool(raw_entry[-1]):
            first_party_rows.append(tuple(raw_entry[:-1]))
        else:
            regular_rows.append(tuple(raw_entry[:-1]))
    copied = await _copy_partition_rows(driver, name, prepare, regular_rows, parent_query, is_first_party=False)
    copied += await _copy_partition_rows(driver, name, prepare, first_party_rows, parent_query, is_first_party=True)
    return copied


async def _stage_channel(driver, name, source, prepare) -> int | None:
    """Return staged rows, including zero, or None to replay an oversized channel in SQL."""
    if driver.is_in_transaction() is not True:
        raise RuntimeError("partial payer COPY requires its executing transaction")
    if not _is_v3_prepare(prepare):
        raise RuntimeError("partial payer staging requires prepare_payer_evidence_v3")
    await driver.execute(f"""CREATE TEMP TABLE {name} (
        npi bigint NOT NULL, building_key text NOT NULL, compat_sig text NOT NULL,
        parent_key text NOT NULL, address_key uuid, is_first_party_operator boolean NOT NULL
    ) ON COMMIT DROP""")
    cursor = await driver.cursor(_observation_sql(source))
    # This expression exceeds the driver's default statement cache limit.
    parent_query = await driver.prepare(_parent_sql())
    count = 0
    while page := await cursor.fetch(_PAGE_ROWS):
        if any(field_val and len(field_val) > _FIELD_LIMIT for entry in page for field_val in entry[1:-1]):
            logger.info(
                "Partial payer channel %s using SQL after oversized input at %d staged rows", source.channel, count
            )
            return None
        count += await _copy_page(driver, name, prepare, page, parent_query)
    if await driver.fetchval(f"SELECT count(*) FROM pg_temp.{name}") != count:
        raise RuntimeError("partial payer stage count differs")
    await driver.execute(f"ANALYZE pg_temp.{name}")
    size = await driver.fetchval(f"SELECT pg_table_size('pg_temp.{name}'::regclass)")
    logger.info("Partial payer channel %s staged %d rows with Rust in %d bytes", source.channel, count, size)
    return count


async def _execute(source, schema, table, config, prepare, fallback):
    """Only insert globally distinct, alias-resolved pairs after the whole channel is ready."""
    name = "payer_page_" + uuid4().hex
    async with admission.native_transaction() as session:
        await admission._native()._apply_entity_address_transaction_settings()
        driver = await _copy_driver(session)
        staged = await _stage_channel(driver, name, source, prepare)
        if staged is not None:
            statement = scoring.insert_payer_observations_sql(
                schema,
                table,
                config,
                source,
                prepared=name,
                has_prepared_address_key=True,
                has_prepared_compat_sig=True,
                has_prepared_first_party=True,
            )
            return await admission.tuned_status(statement)
    return await admission.tuned_status(fallback)
