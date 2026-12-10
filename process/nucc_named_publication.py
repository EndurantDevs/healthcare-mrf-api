# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Prepare a private ordinary taxonomy edition and exchange its qualified serving name."""

import os
from uuid import UUID, uuid4

from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from process import reference_family_archive as native
from process import reference_family_result_generation as generations
from process.nucc_retention_read_view import require_unretained_nucc_relations
from process.procedure_taxonomy_signals import mark_procedure_taxonomy_inputs_changed, procedure_taxonomy_publisher_role
from process.scoped_catalog_named_storage import qualified, run_cutover, swap_tables

TABLE = "nucc_taxonomy"


def is_enabled():
    """Enable the named writer and readers after the destination grants have been migrated."""
    return os.getenv("HLTHPRT_NUCC_NAMED_PUBLICATION", "").strip().lower() in {"1", "true", "yes", "on"}


class PublisherDatabase:
    """Open transactions only on the publisher DSN selected for this worker."""

    def __init__(self):
        try:
            url = make_url(os.environ["HLTHPRT_NUCC_PUBLICATION_DSN"])
            if url.drivername not in {"postgresql", "postgresql+asyncpg"} or not url.username or not url.database:
                raise ValueError
        except ArgumentError, KeyError, ValueError:
            raise ValueError("taxonomy publisher connection is required") from None
        self.engine = create_async_engine(
            url.set(drivername="postgresql+asyncpg"), poolclass=NullPool, hide_parameters=True
        )
        self.sessions = async_sessionmaker(self.engine, expire_on_commit=False)

    def transaction(self):
        """Keep COPY and its surrounding statements on the selected publisher connection."""
        return self.sessions.begin()

    async def disconnect(self):
        """Release connections, allowing the finalizer to reopen only this publisher DSN."""
        await self.engine.dispose()


def _namespace(kind, identifier):
    return f"nucc_{kind}_{UUID(identifier).hex}"


async def _authority(session, schema, *, lock=False):
    return await generations.read_reference_family_result_generation_authority(
        session, importer_id="nucc", schema_name=schema, lock=lock
    )


async def _require_unregistered(session, schema):
    ledger = qualified(schema, "cms_native_input_revision")
    if await session.scalar(text("SELECT to_regclass(:ledger) IS NULL"), {"ledger": ledger}):
        return
    if await session.scalar(
        text(f"SELECT EXISTS(SELECT FROM {ledger} WHERE schema_name=:schema AND table_name=:name)"),
        {"schema": schema, "name": TABLE},
    ):
        raise native.ReferenceFamilyArchiveError("registered taxonomy requires its existing publication path")


async def prepare(session, schema, *, identifier=None):
    """Allocate a private attempt namespace before acquisition against a named predecessor."""
    identifier = identifier or uuid4().hex
    candidate = _namespace("candidate", identifier)
    owner, _readers = native.model_family_roles()
    await _require_unregistered(session, schema)
    previous = await _authority(session, schema)
    if previous.relations not in (None, ((schema, TABLE),)):
        raise native.ReferenceFamilyArchiveError("ordinary taxonomy predecessor is not the fixed serving relation")
    await session.execute(text(f"CREATE SCHEMA {native._quoted(candidate)}"))
    await session.execute(text(f"GRANT USAGE,CREATE ON SCHEMA {native._quoted(candidate)} TO {native._quoted(owner)}"))
    await native._create_model_heaps(
        session, native.reference_family_spec("nucc"), candidate, create_indexes=False, ordinary_heaps=True
    )
    return {"schema": schema, "identifier": identifier, "previous": previous.as_dict()}


async def copy_batch(session, stage, model, records):
    """COPY one bounded batch into the original attempt's private taxonomy table."""
    schema = _namespace("candidate", stage["identifier"])
    await native._lock_family(session, schema, (TABLE,), "ROW EXCLUSIVE")
    columns = tuple(model.__table__.columns.keys())
    await native.native_copy_record_batch(
        session,
        model,
        schema_name=schema,
        table_name=TABLE,
        columns=columns,
        records=[tuple(record.get(name) for name in columns) for record in records],
    )


async def _grant_readers(session, candidate, live):
    from process.provider_directory_generic_source_provision import freeze_fhir_source_snapshot

    owner, readers = native.model_family_roles()
    taxonomy = procedure_taxonomy_publisher_role(live)
    driver = await native._native_model_copy_driver(session, ("execute", "fetch", "fetchval"))
    await freeze_fhir_source_snapshot(
        driver,
        candidate,
        namespace_owner=owner,
        reader_roles=(*readers, taxonomy) if taxonomy and taxonomy not in readers else readers,
        application_roles=(),
        relation_names=(TABLE,),
        freeze_schema=False,
    )
    grants = await driver.fetch(
        "SELECT a.attname AS column_name, CASE WHEN acl.grantee=0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(acl.grantee)) END AS reader "
        "FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
        "CROSS JOIN LATERAL (SELECT 0 AS attnum UNION ALL SELECT attnum FROM pg_catalog.pg_attribute "
        "WHERE attrelid=c.oid AND attnum>0 AND NOT attisdropped) col "
        "LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid AND a.attnum=col.attnum "
        "CROSS JOIN LATERAL pg_catalog.aclexplode(pg_catalog.pg_get_acl('pg_class'::regclass,c.oid,col.attnum)) acl "
        "WHERE n.nspname=$1 AND c.relname=$2 AND acl.privilege_type='SELECT'",
        live,
        TABLE,
    )
    for grant in grants:
        column = " (" + native._quoted(grant["column_name"]) + ")" if grant["column_name"] else ""
        await driver.execute(f"GRANT SELECT{column} ON TABLE {qualified(candidate, TABLE)} TO {grant['reader']}")
    return tuple(
        sorted(
            {native._quoted(role) for role in (*readers, *((taxonomy,) if taxonomy else ()))}
            | {grant["reader"] for grant in grants}
        )
    )


async def _advance(session, schema, current, previous=None):
    """Keep local generations monotonic when publishing or restoring a retained origin."""
    local = current.local_generation + 1
    if local > 2**63 - 1:
        raise native.ReferenceFamilyArchiveError("taxonomy local generation is exhausted")
    origin = previous.serving_generation if previous else None
    is_local_source = previous is None
    revision_by_field = {
        "local": local,
        "origin": current.local_lineage_id if is_local_source else origin.origin_lineage_id if origin else None,
        "generation": local if is_local_source else origin.origin_generation if origin else None,
        "published": origin.published_at if origin else None,
        "schema": schema if is_local_source or origin else None,
        "names": [TABLE] if is_local_source or origin else None,
    }
    timestamp = "clock_timestamp()" if is_local_source else "CAST(:published AS timestamptz)"
    table = qualified(schema, generations.TABLE_NAME)
    installed_revision = (
        (
            await session.execute(
                text(
                    f"UPDATE {table} SET local_generation=:local,origin_lineage_id=CAST(:origin AS uuid),"
                    f"origin_generation=:generation,published_at={timestamp},serving_schema=:schema,serving_relation_names=CAST(:names AS text[]),"
                    "source_revision_tracked=FALSE WHERE importer_id='nucc' RETURNING importer_id,local_lineage_id,local_generation,"
                    "origin_lineage_id,origin_generation,published_at,serving_schema,serving_relation_names"
                ),
                revision_by_field,
            )
        )
        .mappings()
        .one()
    )
    await mark_procedure_taxonomy_inputs_changed(schema, lambda sql: session.execute(text(sql)))
    return generations.validate_reference_family_result_generation_authority(installed_revision).as_dict()


async def _current(session, schema, expected):
    current = await _authority(session, schema, lock=True)
    await _require_unregistered(session, schema)
    if current.as_dict() != expected:
        raise native.ReferenceFamilyArchiveError("ordinary taxonomy predecessor changed")
    await native._lock_family(session, schema, (TABLE,), "ACCESS SHARE")
    await require_unretained_nucc_relations(session, schema_name=schema, relation_names=(TABLE,))
    return current


async def publish(session, stage, expected_rows, terminal):
    """Validate and grant private storage before the brief retryable name switch."""
    schema = stage["schema"]
    candidate = _namespace("candidate", stage["identifier"])
    retained = _namespace("previous", stage["identifier"])
    await native._lock_family(session, candidate, (TABLE,), "ACCESS EXCLUSIVE", nowait=True)
    await native._create_model_indexes(
        session, native.reference_family_spec("nucc"), candidate, create_constraints=True
    )
    readers = await _grant_readers(session, candidate, schema)
    count = (await native._validate_nucc_table_set(session, candidate, TABLE))["row_count"]
    if count != expected_rows:
        raise native.ReferenceFamilyArchiveError("taxonomy parsed and staged census differ")
    current = await _current(session, schema, stage["previous"])
    await session.execute(text(f"CREATE SCHEMA {native._quoted(retained)}"))
    await session.execute(
        text(f"GRANT USAGE ON SCHEMA {native._quoted(candidate)}, {native._quoted(retained)} TO {', '.join(readers)}")
    )
    receipt_by_field = {**stage, "installed": await _advance(session, schema, current)}
    result = await terminal(count, receipt_by_field)

    async def exchange():
        """Run only the two metadata moves under the short lock timeout."""
        await swap_tables(session, schema, candidate, retained, (TABLE,))

    await run_cutover(session, (), exchange)
    return result


async def rollback(session, receipt):
    """Restore both the exact retained table and its origin, refusing intervening publications."""
    schema = native._schema_name(receipt["schema"])
    retained = _namespace("previous", receipt["identifier"])
    parked = _namespace("candidate", receipt["identifier"])
    prior = receipt["previous"]
    if prior["importer_id"] != "nucc" or prior["relations"] not in (
        None,
        [{"schema_name": schema, "relation_name": TABLE}],
    ):
        raise native.ReferenceFamilyArchiveError("taxonomy rollback predecessor differs")
    prior = generations.validate_reference_family_result_generation_authority(
        {**prior, **(prior["serving_generation"] or {})}
    )

    current = await _current(session, schema, receipt["installed"])
    await native._lock_family(session, retained, (TABLE,), "ACCESS SHARE", nowait=True)
    await require_unretained_nucc_relations(session, schema_name=retained, relation_names=(TABLE,))
    restored = await _advance(session, schema, current, prior)

    async def exchange():
        """Run only the two metadata moves under the short lock timeout."""
        await swap_tables(session, schema, retained, parked, (TABLE,))

    await run_cutover(session, (), exchange)
    return restored


async def cleanup_candidate(session, stage):
    """Remove only a failed private candidate. An emptied, committed namespace remains for rollback."""
    schema = _namespace("candidate", stage["identifier"])
    relation = qualified(schema, TABLE)
    retained = _namespace("previous", stage["identifier"])
    if await session.scalar(
        text("SELECT to_regclass(:relation) IS NOT NULL AND to_regnamespace(:retained) IS NULL"),
        {"relation": relation, "retained": retained},
    ):
        await session.execute(text(f"DROP TABLE {relation}"))
        await session.execute(text(f"DROP SCHEMA {native._quoted(schema)}"))


async def committed_times(session, stage, result, observed, attempt, started, format_times):
    """Resolve a lost commit response against the original run and named serving generation."""
    progress = observed["progress"] or {}
    if progress.get("attempt_id") != attempt or progress.get("attempt_started_at") != started:
        raise native.ReferenceFamilyArchiveError("taxonomy publication attempt changed")
    if observed["status"] == "running":
        return None
    metrics = observed["metrics"] or {}
    if (
        observed["status"] != "succeeded"
        or observed["error"] is not None
        or progress.get("phase") != "nucc published"
        or metrics.get("rows") != result["rows"]
        or metrics.get("nucc_named_publication") != result["publication"]
        or (await _authority(session, stage["schema"])).as_dict() != result["publication"]["installed"]
    ):
        raise native.ReferenceFamilyArchiveError("taxonomy publication readback differs")
    return format_times(observed)
