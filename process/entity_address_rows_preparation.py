# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Prepare one source snapshot through admitted, named Address scratch."""

from __future__ import annotations

import asyncio
import io
from contextlib import asynccontextmanager
from uuid import uuid4

from db.plan_release_storage import storage_relation
from process import entity_address_aggregation_batch as aggregation
from process import entity_address_batch as address_batches
from process import entity_address_ordinary_preparation as ordinary_preparation
from process import entity_address_preparation_admission as admission
from process import entity_address_rows_native as rows
from process.provider_directory_projection_stage import _copy_driver


def _normalized_expressions(sql):
    return {
        "first_line_norm": sql._alnum_norm_expr("s.first_line"),
        "second_line_norm": sql._alnum_norm_expr("s.second_line"),
        "city_norm": sql._alnum_norm_expr("s.city_name"),
        "state_code": sql._state_norm_expr("s.state_name"),
        "zip5": sql._zip5_norm_expr("s.postal_code"),
        "country_norm": sql._state_norm_expr("s.country_code"),
        "telephone_digits": sql._phone_norm_expr("s.telephone_number"),
    }


def _prepared_schema_select(sql, candidate, include_base_address_version):
    expression_by_field = rows.source_value_expressions(sql)
    if not include_base_address_version:
        expression_by_field["base_address_version"] = "NULL::text"
    sanitized_sql = ", ".join(f"({expression})::text AS {field}" for field, expression in expression_by_field.items())
    normalized_sql = ", ".join(
        f"({expression})::text AS {field}" for field, expression in _normalized_expressions(sql).items()
    )
    return (
        f"WITH s AS (SELECT b.row_id, {sanitized_sql} FROM {candidate} b) "
        f"SELECT s.*, {normalized_sql}, FALSE AS native_case_safe, FALSE AS native_contact_safe FROM s"
    )


async def _create_scratch(sql, schema, name, statement, created_names, row_scratch):
    async def create():
        """Record the candidate name before forwarding pending create cancellation."""
        await admission.create_stage_sql(schema, name, statement, row_scratch=row_scratch)
        created_names.add(name)

    await admission._finish_owned_operation(create)


async def _drop_scratch(sql, schema, names, created_names):
    scope = admission._ADMISSION.get() or ordinary_preparation.current()
    for name in reversed(names):
        if scope is not None:
            if name in scope.owned_relations:
                await admission.drop_stage(schema, name)
            continue
        if name not in created_names:
            continue
        async with admission.native_transaction():
            relation = storage_relation(schema, name)
            await sql.db.status("SET LOCAL lock_timeout='500ms'")
            await sql.db.status(f"LOCK TABLE {relation} IN ACCESS SHARE MODE NOWAIT")
            await admission.drop_stage(schema, name)


@asynccontextmanager
async def _scratch_tables(sql, schema, source_select, include_base_address_version, row_scratch):
    suffix = uuid4().hex
    names = (f"address_rows_input_{suffix}", f"address_rows_prepared_{suffix}")
    if (owned := ordinary_preparation.current()) is not None:
        owned.declare(names)
    candidate = storage_relation(schema, names[0])
    prepared = storage_relation(schema, names[1])
    created_names = set()
    try:
        await _create_scratch(
            sql,
            schema,
            names[0],
            f"CREATE UNLOGGED TABLE {candidate} AS SELECT row_number() OVER ()::bigint AS row_id, b.* "
            f"FROM ({source_select}) b WITH NO DATA",
            created_names,
            row_scratch,
        )
        schema_select = _prepared_schema_select(sql, candidate, include_base_address_version)
        await _create_scratch(
            sql,
            schema,
            names[1],
            f"CREATE UNLOGGED TABLE {prepared} AS {schema_select} WITH NO DATA",
            created_names,
            row_scratch,
        )
        yield names, created_names, schema_select
    finally:
        await admission._finish_owned_operation(lambda: _drop_scratch(sql, schema, names, created_names))
        admission.finish_row_scratch(row_scratch)


async def _candidate_metadata(driver, schema, name):
    """Qualify actual column behavior while per-row guards retain Unicode SQL."""
    metadata = await driver.fetch(
        "SELECT attname,attcollation<>0 AS is_collatable FROM pg_attribute "
        "WHERE attrelid=to_regclass($1) AND attnum>0 AND NOT attisdropped ORDER BY attnum",
        f"{schema}.{name}",
    )
    fields = [entry["attname"] for entry in metadata if entry["is_collatable"]]
    probes = []
    for field in fields:
        column = '"' + field.replace('"', '""') + '"'
        prefix = f"left(COALESCE(b.{column}::text,''),0)"
        probes.append(
            f"convert_to(lower({prefix}||$1),'UTF8')=convert_to($2,'UTF8') AND "
            f"convert_to(upper({prefix}||$2),'UTF8')=convert_to($1,'UTF8') AND "
            f"convert_to(regexp_replace(lower({prefix}||$3),'[^a-z0-9]','','g'),'UTF8')=convert_to($4,'UTF8') AND "
            f"convert_to(regexp_replace({prefix}||$3,'[^0-9]','','g'),'UTF8')=convert_to('0123456789','UTF8')"
        )
    qualified = (
        await driver.fetchrow(
            f"SELECT {','.join(probes)} FROM {storage_relation(schema, name)} b LIMIT 1",
            "ABCDEFGHIJKLMNOPQRSTUVWXYZ",
            "abcdefghijklmnopqrstuvwxyz",
            "".join(chr(code_point) for code_point in range(1, 128)),
            "0123456789abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz",
        )
        if probes
        else None
    )
    qualified_by_field = dict(zip(fields, qualified or [True] * len(fields), strict=True))
    return [
        dict(attname=entry["attname"], is_case_qualified=qualified_by_field.get(entry["attname"], False))
        for entry in metadata
    ]


def _source_projection(sql, metadata, candidate, prepared):
    qualified_by_name = {entry["attname"]: entry["is_case_qualified"] for entry in metadata}
    expression_by_field = rows.prepared_value_expressions(
        sql,
        case_qualified=all(
            qualified_by_name.get(field, False)
            for field in ("first_line", "second_line", "city_name", "state_name", "country_code")
        ),
        contact_qualified=all(
            qualified_by_name.get(field, False) for field in ("country_code", "telephone_number", "fax_number")
        ),
    )
    columns = [
        f"({expression_by_field[field]}) AS {field}" if field in rows.TEXT_COLUMNS else f'b."{field}"'
        for field in qualified_by_name
        if field != "row_id"
    ]
    columns.extend(f"({expression_by_field[field]}) AS {field}" for field in rows.CONTACT_COLUMNS)
    columns.extend(f"({expression_by_field[field]}) AS prepared_{field}" for field in rows.NORMALIZED_COLUMNS)
    return f"SELECT {', '.join(columns)} FROM {candidate} b JOIN {prepared} p USING(row_id)"


def _input_lengths(include_base_address_version):
    return [
        "0"
        if field == "base_address_version" and not include_base_address_version
        else f"COALESCE(octet_length(b.{field}::text),0)"
        for field in rows.TEXT_COLUMNS
    ]


async def _batch_end(driver, candidate, first_id, include_base_address_version):
    lengths = _input_lengths(include_base_address_version)
    return await driver.fetchval(
        "WITH batch AS (SELECT row_id, 66::bigint+" + "+".join(lengths) + " AS row_bytes, "
        f"GREATEST({','.join(lengths)})<=$3 AS is_bounded FROM {candidate} b "
        "WHERE row_id BETWEEN $1 AND $2), budget AS (SELECT row_id, "
        "sum(row_bytes) OVER (ORDER BY row_id) AS total_bytes, "
        "bool_and(is_bounded) OVER (ORDER BY row_id) AS is_bounded FROM batch) "
        "SELECT max(row_id) FILTER (WHERE total_bytes<=$4 AND is_bounded) FROM budget",
        first_id,
        first_id + rows.MAX_ROWS - 1,
        rows.MAX_FIELD_BYTES,
        rows.MAX_INPUT_BYTES - 21,
    )


class _BoundedCopyBuffer(io.BytesIO):
    def write(self, value):
        """Refuse bytes beyond the exact batch budget before retaining the chunk."""
        if self.tell() + len(value) > rows.MAX_INPUT_BYTES:
            raise RuntimeError("address row export exceeded its measured byte budget")
        return super().write(value)


async def _prepare_bytes(payload):
    from process.uhc_flex_practitioner_async_safety import drain_operation

    return await drain_operation(
        asyncio.to_thread(rows.prepare_entity_address_rows, payload), preserve_cancellation=True
    )


async def _export_batch_bytes(driver, candidate, first_id, last_id, include_base_address_version):
    input_bytes = _BoundedCopyBuffer()
    await driver.copy_from_query(
        f"SELECT {rows.input_projection_sql(include_base_address_version=include_base_address_version)} "
        f"FROM {candidate} b WHERE row_id BETWEEN $1 AND $2 ORDER BY row_id",
        first_id,
        last_id,
        output=input_bytes,
        format="binary",
    )
    return input_bytes.getvalue()


async def _write_prepared_batch(driver, schema, prepared_name, prepared_bytes, count, expected_rows):
    copied = await driver.copy_to_table(
        prepared_name, schema_name=schema, source=io.BytesIO(prepared_bytes), format="binary"
    )
    if count != expected_rows or copied != f"COPY {count}":
        raise RuntimeError("address row native COPY accounting differs")


async def _copy_batch(driver, schema, names, first_id, last_id, include_base_address_version):
    candidate = storage_relation(schema, names[0])
    payload = await _export_batch_bytes(driver, candidate, first_id, last_id, include_base_address_version)
    prepared, count = await _prepare_bytes(payload)
    await _write_prepared_batch(driver, schema, names[1], prepared, count, last_id - first_id + 1)


_DEFAULT_BATCH_END = _batch_end
_DEFAULT_COPY_BATCH = _copy_batch


async def _uniform_batch_ranges(driver, candidate, include_base_address_version):
    """Return fixed MAX_ROWS ranges when one scan proves every row fits the byte budget."""
    lengths = _input_lengths(include_base_address_version)
    probe = await driver.fetchrow(
        "SELECT COALESCE(max(row_id), 0) AS last_id, "
        "COALESCE(max(66::bigint + " + "+".join(lengths) + "), 0) AS max_row_bytes, "
        f"COALESCE(max(GREATEST({','.join(lengths)})), 0) AS max_field_bytes "
        f"FROM {candidate} b"
    )
    if probe is None:
        return None
    last_id = int(probe["last_id"] or 0)
    if last_id <= 0:
        return 0, []
    max_row_bytes = int(probe["max_row_bytes"] or 0)
    max_field_bytes = int(probe["max_field_bytes"] or 0)
    if max_field_bytes > rows.MAX_FIELD_BYTES:
        return None
    budget_bytes = rows.MAX_INPUT_BYTES - 21
    max_safe_rows = min(rows.MAX_ROWS, budget_bytes // max(66, max_row_bytes))
    if max_safe_rows < 1 or max_safe_rows * 2 < rows.MAX_ROWS:
        return None
    ranges = [(start, min(last_id, start + max_safe_rows - 1)) for start in range(1, last_id + 1, max_safe_rows)]
    return last_id, ranges


async def _fill_uniform_batches_pipelined(driver, schema, names, batch_ranges, include_base_address_version):
    """Overlap Rust row preparation of batch N with PostgreSQL COPY OUT of batch N+1."""
    from process.uhc_flex_practitioner_async_safety import drain_operation

    candidate = storage_relation(schema, names[0])
    pending: tuple[asyncio.Task, int] | None = None
    try:
        for first_id, last_id in batch_ranges:
            await admission.check_owned_storage()
            payload = await _export_batch_bytes(driver, candidate, first_id, last_id, include_base_address_version)
            next_task = asyncio.create_task(_prepare_bytes(payload))
            if pending is not None:
                prev_task, prev_expected = pending
                prepared, count = await prev_task
                await _write_prepared_batch(driver, schema, names[1], prepared, count, prev_expected)
            pending = (next_task, last_id - first_id + 1)
        if pending is not None:
            prev_task, prev_expected = pending
            prepared, count = await prev_task
            await _write_prepared_batch(driver, schema, names[1], prepared, count, prev_expected)
            pending = None
    finally:
        if pending is not None and not pending[0].done():
            pending[0].cancel()
            await drain_operation(asyncio.gather(pending[0], return_exceptions=True), preserve_cancellation=True)


async def _fill_prepared_rows(driver, schema, names, schema_select, include_base_address_version, *, index_sql=None):
    candidate = storage_relation(schema, names[0])
    prepared = storage_relation(schema, names[1])
    can_pipeline = (
        _batch_end is _DEFAULT_BATCH_END
        and _copy_batch is _DEFAULT_COPY_BATCH
        and callable(getattr(driver, "fetchrow", None))
        and callable(getattr(driver, "copy_from_query", None))
        and callable(getattr(driver, "copy_to_table", None))
    )
    planned = await _uniform_batch_ranges(driver, candidate, include_base_address_version) if can_pipeline else None
    if planned is not None:
        last_id, batch_ranges = planned
        await _fill_uniform_batches_pipelined(driver, schema, names, batch_ranges, include_base_address_version)
    else:
        last_id = await driver.fetchval(f"SELECT COALESCE(max(row_id),0) FROM {candidate}")
        first_id = 1
        while first_id <= last_id:
            await admission.check_owned_storage()
            batch_end = await _batch_end(driver, candidate, first_id, include_base_address_version)
            if batch_end is None:
                await driver.execute(f"INSERT INTO {prepared} {schema_select} WHERE s.row_id=$1", first_id)
                batch_end = first_id
            else:
                await _copy_batch(driver, schema, names, first_id, batch_end, include_base_address_version)
            first_id = batch_end + 1
    if index_sql is not None:
        await index_sql(f"CREATE UNIQUE INDEX ON {prepared}(row_id)")
    await driver.execute(f"LOCK TABLE {prepared} IN SHARE MODE NOWAIT")
    if await driver.fetchval(
        f"SELECT (SELECT count(*) FROM {prepared})<>$1 OR EXISTS(SELECT FROM {candidate} b "
        f"LEFT JOIN {prepared} p USING(row_id) WHERE p.row_id IS NULL)",
        last_id,
    ):
        raise RuntimeError("address row candidate census differs")


async def _consume_candidate(
    sql, schema, source_select, names, schema_select, include_base_address_version, consume, row_scratch
):
    candidate = storage_relation(schema, names[0])
    prepared = storage_relation(schema, names[1])
    async with admission.native_transaction(row_scratch=row_scratch) as session:
        await sql._apply_entity_address_transaction_settings()
        await sql.db.status(f"LOCK TABLE {candidate}, {prepared} IN SHARE MODE NOWAIT")
        driver = await _copy_driver(session)
        if driver.is_in_transaction() is not True:
            raise RuntimeError("address row COPY requires its executing transaction")
        await admission.check_owned_storage()
        await driver.execute(
            f"INSERT INTO {candidate} SELECT row_number() OVER ()::bigint, b.* FROM ({source_select}) b"
        )
        await sql.db.status(f"CREATE UNIQUE INDEX ON {candidate}(row_id)")
        metadata = await _candidate_metadata(driver, schema, names[0])
        await _fill_prepared_rows(
            driver, schema, names, schema_select, include_base_address_version, index_sql=sql.db.status
        )
        await admission.check_owned_storage()
        return await consume(_source_projection(sql, metadata, candidate, prepared), native_prepared=True)


async def run_prepared_source(sql, schema, source_select, consume, *, include_base_address_version=True):
    """Execute one source once, consume prepared rows atomically, and retire exact scratch."""
    if rows.native_preparation_module() is None:
        if admission._ADMISSION.get() is not None:
            raise RuntimeError("admitted address row native preparation is unavailable")
        return await consume(source_select, native_prepared=False)
    row_scratch = admission.issue_row_scratch()
    async with _scratch_tables(sql, schema, source_select, include_base_address_version, row_scratch) as (
        names,
        _created_names,
        schema_select,
    ):
        return await _consume_candidate(
            sql, schema, source_select, names, schema_select, include_base_address_version, consume, row_scratch
        )


async def run_prepared_source_phase(
    sql, db_schema, source_select, build_sql, phase_options, *, include_base_address_version=True, stage_table=None
):
    """Share bounded source preparation across raw loading and direct materialization."""

    async def consume(select_sql, *, native_prepared):
        """Keep source progress and the final insert on the original admitted backend."""
        async with address_batches.prepared_source(
            sql, db_schema, select_sql, enabled=native_prepared and not include_base_address_version
        ):
            if native_prepared and not include_base_address_version and stage_table is not None:
                return await aggregation.materialize_direct(
                    sql, db_schema, stage_table, select_sql, build_sql, phase_options
                )
            return await sql._run_sql_phase(build_sql(select_sql, native_prepared=native_prepared), **phase_options)

    return await run_prepared_source(
        sql,
        db_schema,
        source_select,
        consume,
        include_base_address_version=include_base_address_version,
    )
