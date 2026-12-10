# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded Geo reduction, native COPY and one original transactional heap cut."""

import asyncio
import os
import time
from dataclasses import dataclass, replace
from uuid import uuid4

from sqlalchemy import text

from db.models import GeoZipLookup
from db.plan_release_storage import storage_identifier, storage_relation
from process import reference_family_result_generation as generation
from process.geo_source_storage import ROOT, replay_geo_reads, require, require_geo_storage
from process.native_copy_cleanup import cleanup_interrupted_copy
from process.provider_directory_generic_source_policy import bound_publisher, source_publisher_body, source_transaction
from process.provider_directory_generic_source_storage import _close_grants

MAX_ROWS = 2000
MAX_BYTES = 16 * 1024 * 1024
MAX_SECONDS = 300
COLUMNS = tuple(str(column.name) for column in GeoZipLookup.__table__.columns)


@dataclass(frozen=True)
class GeoCandidate:
    """Qualified candidate and predecessor locations for the publication transaction."""

    schema: str
    serving_schema: str
    retained_schema: str
    raw: str
    stage: str
    authority: object
    deadline: float


def record_bytes(record):
    """Bound binary field framing conservatively before entering COPY."""
    return 64 + sum(32 + len(str(value).encode("utf-8")) for value in record)


async def _copy(session, schema, name, columns, records, deadline):
    require(0 < len(records) <= MAX_ROWS and sum(map(record_bytes, records)) <= MAX_BYTES, "copy_budget_exceeded")
    remaining = deadline - time.monotonic()
    require(0 < remaining <= MAX_SECONDS, "deadline_exceeded")
    driver = bound_publisher().connection
    try:
        async with asyncio.timeout(remaining):
            result = await driver.copy_records_to_table(
                name,
                schema_name=schema,
                columns=columns,
                records=records,
                timeout=remaining,
            )
    except (asyncio.CancelledError, TimeoutError) as interruption:
        await cleanup_interrupted_copy(session, driver, interruption)
        raise
    require(result == f"COPY {len(records)}", "copy_count_changed")


async def _prepare(session, schema, deadline):
    await require_geo_storage(session, schema_name=schema, is_incumbent=True)
    authority = await generation.read_reference_family_result_generation_authority(
        session,
        importer_id="geo",
        schema_name=schema,
    )
    require(
        authority.relations is None
        or authority.relations == generation.declared_reference_family_relations("geo", schema),
        "incumbent_changed",
    )
    from process.reference_family_archive import reference_family_predecessor_schema

    token = uuid4()
    candidate = GeoCandidate(
        "geo_build_" + token.hex,
        schema,
        reference_family_predecessor_schema(token),
        "geo_raw",
        ROOT,
        authority,
        deadline,
    )
    publisher = bound_publisher()
    async with source_publisher_body(session):
        for namespace in (candidate.schema, candidate.retained_schema):
            await session.execute(
                text(
                    f"CREATE SCHEMA {storage_identifier(namespace)} AUTHORIZATION {storage_identifier(publisher.policy.owner_role)}"
                )
            )
    root = storage_relation(schema, ROOT)
    await session.execute(
        text(
            f"CREATE TABLE {storage_relation(candidate.schema, candidate.raw)} "
            f"(LIKE {root} INCLUDING CONSTRAINTS EXCLUDING INDEXES,"
            "source_ordinal bigint NOT NULL,source_batch bigint NOT NULL)"
        )
    )
    await session.execute(
        text(
            f"CREATE TABLE {storage_relation(candidate.schema, candidate.stage)} (LIKE {root} INCLUDING CONSTRAINTS EXCLUDING INDEXES)"
        )
    )
    for name in (candidate.raw, candidate.stage):
        await _close_grants(publisher.connection, replace(publisher.policy, schema=candidate.schema), name)
    return candidate


async def _load(session, candidate, rows):
    columns = (*COLUMNS, "source_ordinal", "source_batch")
    records, total, size = [], 0, 0
    for row in rows:
        require(time.monotonic() < candidate.deadline, "deadline_exceeded")
        record = tuple(row[name] for name in COLUMNS) + (total, total // MAX_ROWS)
        footprint = record_bytes(record)
        require(footprint <= MAX_BYTES, "copy_row_oversized")
        if records and (len(records) == MAX_ROWS or size + footprint > MAX_BYTES):
            await _copy(session, candidate.schema, candidate.raw, columns, records, candidate.deadline)
            records, size = [], 0
        records.append(record)
        size += footprint
        total += 1
    if records:
        await _copy(session, candidate.schema, candidate.raw, columns, records, candidate.deadline)
    return total


async def _reduce(session, candidate):
    raw = storage_relation(candidate.schema, candidate.raw)
    await session.execute(text(f"CREATE INDEX ON {raw} (source_batch,zip_code)"))
    await session.execute(text(f"CREATE INDEX ON {raw} (zip_code,source_ordinal DESC)"))
    duplicates = await session.scalar(
        text(f"SELECT EXISTS(SELECT FROM {raw} GROUP BY source_batch,zip_code HAVING count(*)>1)")
    )
    require(not duplicates, "duplicate_zip_in_batch")
    columns = ",".join(storage_identifier(name) for name in COLUMNS)
    last = None
    while True:
        records = (
            await session.execute(
                text(
                    f"SELECT DISTINCT ON(zip_code) {columns} FROM {raw} "
                    "WHERE CAST(:last AS varchar) IS NULL OR zip_code>:last "
                    "ORDER BY zip_code,source_ordinal DESC LIMIT 2000"
                ),
                {"last": last},
            )
        ).all()
        if not records:
            return
        await _copy(
            session, candidate.schema, candidate.stage, COLUMNS, [tuple(row) for row in records], candidate.deadline
        )
        last = records[-1][0]


async def _finish(session, candidate):
    stage = storage_relation(candidate.schema, candidate.stage)
    await session.execute(text(f"ALTER TABLE {stage} ADD PRIMARY KEY(zip_code)"))
    for index in GeoZipLookup.__my_additional_indexes__:
        columns = ",".join(storage_identifier(name) for name in index["index_elements"])
        name = storage_identifier(ROOT + "_idx_" + index["name"])
        await session.execute(text(f"CREATE INDEX {name} ON {stage} ({columns})"))
    await require_geo_storage(session, schema_name=candidate.schema, relation_name=candidate.stage)
    columns = ",".join(storage_identifier(name) for name in COLUMNS)
    raw = storage_relation(candidate.schema, candidate.raw)
    differs = await session.scalar(
        text(
            f"WITH expected AS(SELECT DISTINCT ON(zip_code) {columns} FROM {raw} ORDER BY zip_code,source_ordinal DESC) "
            f"SELECT EXISTS((SELECT {columns} FROM expected EXCEPT SELECT {columns} FROM {stage}) UNION ALL "
            f"(SELECT {columns} FROM {stage} EXCEPT SELECT {columns} FROM expected))"
        )
    )
    require(not differs, "reduction_changed")


async def _publish(session, candidate):
    from process.geo_source_storage import advance_geo_generation, swap_geo_tables
    from process.provider_directory_generic_source_provision import freeze_fhir_source_snapshot

    stage = storage_relation(candidate.schema, ROOT)
    publisher = bound_publisher()
    owner = publisher.policy.owner_role
    await freeze_fhir_source_snapshot(
        publisher.connection,
        candidate.schema,
        namespace_owner=owner,
        reader_roles=(owner, publisher.policy.publisher_role, *publisher.policy.runtime_roles),
        relation_names=(ROOT,),
        freeze_schema=False,
    )
    await replay_geo_reads(session, storage_relation(candidate.serving_schema, ROOT), stage)
    await session.execute(text(f"DROP TABLE {storage_relation(candidate.schema, candidate.raw)}"))

    await advance_geo_generation(session, schema_name=candidate.serving_schema, expected_authority=candidate.authority)
    await swap_geo_tables(
        session,
        serving_schema=candidate.serving_schema,
        candidate_schema=candidate.schema,
        predecessor_schema=candidate.retained_schema,
        drop_empty_schema=True,
    )


async def _require_test_target(session, test_mode):
    """Never let a genuine base-database factory erase the existing test suffix."""
    from process.ext.utils import TEST_DATABASE_SUFFIX

    if test_mode and TEST_DATABASE_SUFFIX:
        expected = os.getenv("HLTHPRT_DB_DATABASE", "postgres") + TEST_DATABASE_SUFFIX
        require(await session.scalar(text("SELECT current_database()")) == expected, "test_database_changed")


async def publish_geo_rows(database, rows, expected_count, *, deadline, test_mode=False):
    """Fail atomically before serving mutation unless every bounded stage check passes."""
    async with source_transaction(database, isolation="repeatable read") as session:
        async with session.begin_nested(), asyncio.timeout_at(deadline):
            await _require_test_target(session, test_mode)
            candidate = await _prepare(session, bound_publisher().policy.schema, deadline)
            total = await _load(session, candidate, rows)
            from process.geo_import import _validate_stable_source_row_count

            _validate_stable_source_row_count(total, expected_count)
            require(total > 0, "source_empty")
            await _reduce(session, candidate)
            await _finish(session, candidate)
            await _publish(session, candidate)
            previous = candidate.authority.serving_generation
            return {"schema": candidate.retained_schema, "generation": previous.as_dict() if previous else None}
