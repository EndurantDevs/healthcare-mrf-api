# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publish prepared source dictionaries and companion tables in a single transaction."""

import logging
from dataclasses import replace
from uuid import uuid4

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from db.connection import db
from db.models import CodeCatalog, CodeCrosswalk
from process import reference_family_archive as native
from process import scoped_catalog_named_generation as generations
from process import scoped_catalog_named_storage as storage
from process import shared_catalog_writer as catalog
from process import shared_catalog_writer_handoff as handoffs
from process import shared_catalog_writer_stage as stage

CLAIMS = {"claims-pricing", "claims-procedures"}
logger = logging.getLogger(__name__)


async def _merge_drug_input(session, input_schema, target_schema):
    """Preserve native upsert fields, including the live lookup's optional description."""
    tables = (
        (
            CodeCatalog,
            ("code_system", "code"),
            ("display_name", "short_description", "is_active", "source", "updated_at"),
        ),
        (
            CodeCrosswalk,
            ("from_system", "from_code", "to_system", "to_code"),
            ("match_type", "confidence", "source", "updated_at"),
        ),
    )
    for model, keys, mutable in tables:
        name = model.__tablename__
        incoming = storage.qualified(input_schema, name)
        target_table = storage.qualified(target_schema, name)
        bad = await session.scalar(
            text(
                f"SELECT EXISTS(SELECT FROM {incoming} WHERE source IS NULL OR "
                "source NOT IN ('cms_partd_provider_drug','drug_api_snapshot','drug_api_live'))"
            )
        )
        if bad:
            raise ValueError("drug dictionary contribution contains an unrelated source")
        column_names = (*keys, *mutable)
        select_fields = ["inc." + field for field in column_names]
        join = ""
        if model is CodeCatalog:
            join = f" LEFT JOIN {target_table} prev USING ({', '.join(keys)})"
            select_fields[column_names.index("short_description")] = (
                "CASE WHEN inc.replace_short_description THEN inc.short_description ELSE prev.short_description END"
            )
        await session.execute(
            text(
                f"INSERT INTO {target_table} ({', '.join(column_names)}) "
                f"SELECT {', '.join(select_fields)} FROM {incoming} inc{join} "
                f"ON CONFLICT ({', '.join(keys)}) DO UPDATE SET "
                + ", ".join(f"{field}=EXCLUDED.{field}" for field in mutable)
            )
        )


async def _require_writer_inputs(session, schema, inputs, companions):
    """Use only the compiled native heaps. Each companion keeps its modeled columns and primary key."""
    from process.mrf_address_publication import _require_native_read_structure
    from process.ms_drg_result_generation import _table_shape

    pairs = [(model, await native._relation_oid(session, schema, model.__tablename__)) for model in inputs]
    await _require_native_read_structure(session, tuple(oid for _, oid in pairs), ())
    for model, oid in pairs:
        if model in companions:
            await _table_shape(session, oid, model)


async def _drop_input(session, schema, names):
    for name in names:
        await session.execute(text(f"DROP TABLE {storage.qualified(schema, name)} RESTRICT"))
    await session.execute(text(f"DROP SCHEMA {native._quoted(schema)} RESTRICT"))


async def _set_terminal(session, run, handoff, status, receipt):
    from process.scoped_catalog_retention import canonical_metadata

    metric = "scoped_catalog_publication" if status == "succeeded" else "scoped_catalog_cancellation"
    phase = "catalog published" if status == "succeeded" else "catalog preparation abandoned"
    expected_status = "finalizing" if status == "succeeded" else "canceling"
    updated = await session.scalar(
        text(
            f"UPDATE {storage.qualified(handoff['schema_name'], 'import_run')} SET status=:status,phase_detail=:phase,"
            "heartbeat_at=timezone('UTC',clock_timestamp()),finished_at=timezone('UTC',clock_timestamp()),"
            "metrics=(metrics::jsonb||CAST(:metrics AS jsonb))::json WHERE run_id=:run AND status=:before "
            "AND finished_at IS NULL AND metrics::jsonb->'scoped_catalog_handoff'=CAST(:handoff AS jsonb) RETURNING run_id"
        ),
        {
            "status": status,
            "phase": phase,
            "run": run["run_id"],
            "before": expected_status,
            "metrics": canonical_metadata({**handoff["metrics"], metric: receipt}),
            "handoff": canonical_metadata(handoff),
        },
    )
    if updated != run["run_id"]:
        raise RuntimeError("catalog writer changed before completion")


async def _contribute(session, importer, incoming, dictionary, companions, target):
    """Apply the existing source-specific merge rules on private heaps."""
    async with db.bind_existing_session(session):
        if importer in CLAIMS:
            from process.claims_pricing import _materialize_code_and_crosswalk_rows

            await _materialize_code_and_crosswalk_rows(
                {model.__name__: model for model in companions}, incoming, target
            )
        elif importer == "drug-claims":
            await _merge_drug_input(session, incoming, target)
        else:
            from process.clinical_reference_publication import merge_dictionary_contribution

            await _require_clinical_sources(session, incoming, dictionary)
            await merge_dictionary_contribution({model: model for model in dictionary}, incoming, target)


async def _require_clinical_sources(session, schema, dictionary):
    """Only clinical source rows may enter the shared dictionary from this stage."""
    from process.clinical_reference_publication import CLINICAL_REFERENCE_SOURCES

    for model in dictionary:
        table = storage.qualified(schema, model.__tablename__)
        invalid = await session.scalar(
            text(
                f"SELECT EXISTS(SELECT FROM {table} WHERE source IS NULL OR NOT (source=ANY(CAST(:sources AS text[]))))"
            ),
            {"sources": list(CLINICAL_REFERENCE_SOURCES)},
        )
        if invalid:
            raise ValueError("clinical dictionary contribution contains an unrelated source")


async def _move_tables(session, source, target, names):
    """Move whole heaps with their dependent indexes and sequences."""
    for name in names:
        await session.execute(
            text(f"ALTER TABLE {storage.qualified(source, name)} SET SCHEMA {native._quoted(target)}")
        )


async def _set_companion_generation(session, schema, importer, expected, updated):
    """Reject an older source or archive transition before swapping its companion tables."""
    current = await handoffs.companion_generation(session, schema, importer, lock=True)
    if current != expected:
        raise RuntimeError("another publication replaced the companion generation")
    await session.execute(
        text(
            f"UPDATE {storage.qualified(schema, 'catalog_writer_generation')} "
            "SET generation=CAST(:generation AS uuid) WHERE importer=:family"
        ),
        {"generation": updated, "family": handoffs.family(importer)},
    )


async def _mark_taxonomy(session, importer, schema):
    """Notify the taxonomy builder of claims changes in the same commit."""
    if importer in CLAIMS:
        from process.procedure_taxonomy_signals import mark_procedure_taxonomy_inputs_changed

        async with db.bind_existing_session(session):
            await mark_procedure_taxonomy_inputs_changed(schema, db.status)


async def _switch_writer(session, current, handoff, candidate, companion_names):
    """Publish the private dictionary and all of this producer's prepared heaps together."""
    incoming, live, importer = handoff["input_schema"], candidate.live_schema, current["importer"]
    await catalog.avoid_index_name_conflicts(session, incoming, live, companion_names)
    existing_names = tuple([name for name in companion_names if await native._relation_oid(session, live, name)])
    previous = handoff["previous_companion_generation"]
    published = str(handoffs.dataset_id(importer, current["run_id"]))
    await _set_companion_generation(session, live, importer, previous, published)
    await _mark_taxonomy(session, importer, live)

    async def record_revision(vector):
        """Mark this run succeeded atomically with the exchange."""
        publication_by_field = {
            "handoff": handoff,
            "retained_schema": candidate.retained_schema,
            "previous_companions": list(existing_names),
            "generation": published,
            "dictionary_generations": vector,
        }
        await _set_terminal(session, current, handoff, "succeeded", publication_by_field)

    async def swap_companions():
        """Move only verified tables after acquiring every required lock."""
        await _move_tables(session, live, candidate.retained_schema, existing_names)
        await _move_tables(session, incoming, live, companion_names)
        await session.execute(text(f"DROP SCHEMA {native._quoted(incoming)} RESTRICT"))

    await catalog.activate_catalog_copy(
        session,
        candidate,
        extra_families=((live, existing_names),) if existing_names else (),
        swap_companions=swap_companions,
        record_revision=record_revision,
    )


def _models(importer):
    """Return the closed dictionary and companion models for this producer."""
    companions = stage.companion_models(importer)
    dictionary = stage.CLINICAL_DICTIONARY if importer == "clinical-reference" else stage.DICTIONARY
    inputs = companions if importer in CLAIMS else (*companions, *dictionary)
    return dictionary, companions, inputs


async def _prepare_writer(session, current, handoff, settings, source_copy):
    """Close acquisition writes and finish validation before requesting a live switch."""
    if not settings.companion_owner:
        raise ValueError("catalog writer requires its companion owner")
    importer, incoming = current["importer"], handoff["input_schema"]
    dictionary, companions, inputs = _models(importer)
    await storage.protect_tables(session, incoming, inputs, settings, candidate=True)
    await _require_writer_inputs(session, incoming, inputs, companions)
    candidate = await catalog.prepare_catalog_copy(
        session,
        settings.schema,
        dictionary,
        settings,
        source_copy,
        identifier=handoffs.dataset_id(importer, current["run_id"]),
    )
    await _contribute(session, importer, incoming, dictionary, companions, candidate.schema)
    await catalog.finish_catalog_copy(session, candidate)
    for model in dictionary:
        if model in inputs:
            await session.execute(text(f"DROP TABLE {storage.qualified(incoming, model.__tablename__)} RESTRICT"))
    companion_names = tuple(model.__tablename__ for model in companions)
    # PostgreSQL requires the new table owner to have CREATE in its current namespace.
    owner = native._quoted(settings.companion_owner)
    await session.execute(text(f"GRANT CREATE ON SCHEMA {native._quoted(incoming)} TO {owner}"))
    await storage.grant_read_access(
        session, incoming, companion_names, replace(settings, owner_role=settings.companion_owner)
    )
    await session.execute(text(f"REVOKE CREATE ON SCHEMA {native._quoted(incoming)} FROM {owner}"))
    if importer in CLAIMS:
        from process.reference_family_dictionary import grant_claims_taxonomy_inputs

        await grant_claims_taxonomy_inputs(session, incoming, settings.schema)
    await _switch_writer(session, current, handoff, candidate, companion_names)


async def complete_writer_handoff(session, run, handoff, settings, *, source_copy):
    """Complete, cancel or replay the selected managed source run."""
    current = await handoffs.current_run(session, settings.schema, run["run_id"])
    handoffs.validate_run(current, handoff)
    status = current["status"]
    if status in {"succeeded", "canceled"}:
        metric = "scoped_catalog_publication" if status == "succeeded" else "scoped_catalog_cancellation"
        receipt = current["metrics"].get(metric)
        if current["finished_at"] is None or type(receipt) is not dict or receipt.get("handoff") != handoff:
            raise ValueError("catalog writer terminal record differs")
        return {"run_id": run["run_id"], "status": status, "replayed": True}
    if status == "canceling":
        _, _, inputs = _models(current["importer"])
        await _drop_input(session, handoff["input_schema"], tuple(model.__tablename__ for model in inputs))
        await _set_terminal(session, current, handoff, "canceled", {"handoff": handoff, "status": "canceled"})
        return {"run_id": run["run_id"], "status": "canceled", "replayed": False}
    if status != "finalizing" or current["finished_at"] is not None or current["error"] is not None:
        raise ValueError("catalog writer is not pending")
    await _prepare_writer(session, current, handoff, settings, source_copy)
    return {"run_id": run["run_id"], "status": "succeeded", "replayed": False}


async def drop_replaced_copies(session, live):
    """Drop retained copies of publications that a newer one replaced; rollback_writer already refuses them."""
    async with session.begin():
        replaced = await session.execute(
            text(
                "SELECT DISTINCT n.nspname FROM (SELECT importer,metrics::jsonb->'scoped_catalog_publication' receipt "
                f"FROM {storage.qualified(live, 'import_run')} WHERE status='succeeded' "
                "AND importer=ANY(CAST(:importers AS text[]))) run "
                f"JOIN {storage.qualified(live, 'catalog_writer_generation')} slot ON slot.importer="
                "CASE run.importer WHEN 'claims-procedures' THEN 'claims-pricing' ELSE run.importer END "
                "JOIN pg_catalog.pg_namespace n ON n.nspname=run.receipt->>'retained_schema' "
                "WHERE n.nspname ~ '^reference_family_predecessor_[0-9a-f]{32}$' "
                "AND run.receipt->>'generation' IS DISTINCT FROM slot.generation::text ORDER BY n.nspname"
            ),
            {"importers": sorted(handoffs.IMPORTERS)},
        )
        schemas = replaced.scalars().all()
    for schema in schemas:
        try:
            async with session.begin():
                await session.execute(text("SET LOCAL lock_timeout='500ms'"))
                tables = await session.execute(
                    text("SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname=:schema ORDER BY tablename"),
                    {"schema": schema},
                )
                await _drop_input(session, schema, tables.scalars().all())
        except DBAPIError as error:
            # A copy that is still being read stays until the next publication.
            logger.warning("kept replaced catalog copy %s: %s", schema, getattr(error.orig, "sqlstate", None))


async def rollback_writer(session, receipt, settings):
    """Restore one producer's predecessor while refusing a newer source or archive swap."""
    handoff = handoffs.validate_handoff(receipt["handoff"])
    live, importer, run_id = handoff["schema_name"], handoff["importer_id"], handoff["run_id"]
    identifier = handoffs.dataset_id(importer, run_id)
    retained = native.reference_family_predecessor_schema(identifier)
    if settings.schema != live or retained != receipt["retained_schema"] or str(identifier) != receipt["generation"]:
        raise ValueError("catalog writer rollback destination differs")
    run = await handoffs.current_run(session, live, run_id, lock=True)
    handoffs.validate_run(run, handoff)
    if run["status"] != "succeeded" or run["metrics"].get("scoped_catalog_publication") != receipt:
        raise ValueError("catalog writer rollback publication differs")
    vector = await generations.read_generations(session, live, lock=True)
    if vector != receipt["dictionary_generations"]:
        raise RuntimeError("another publication replaced the dictionary generation")
    await _set_companion_generation(
        session, live, importer, receipt["generation"], handoff["previous_companion_generation"]
    )
    dictionary, companions, _ = _models(importer)
    dictionary_names = tuple(model.__tablename__ for model in dictionary)
    live_names = (*dictionary_names, *(model.__tablename__ for model in companions))
    previous = tuple(receipt["previous_companions"])
    if not set(previous) <= {model.__tablename__ for model in companions} or len(set(previous)) != len(previous):
        raise RuntimeError("unexpected retained companions")
    previous_names = (*dictionary_names, *previous)
    await catalog.avoid_index_name_conflicts(session, retained, live, previous_names)
    displaced = native.reference_family_predecessor_schema(uuid4())
    await session.execute(
        text(f"CREATE SCHEMA {native._quoted(displaced)} AUTHORIZATION {native._quoted(settings.owner_role)}")
    )
    await session.execute(text(f"REVOKE ALL ON SCHEMA {native._quoted(displaced)} FROM PUBLIC"))
    await _mark_taxonomy(session, importer, live)
    await catalog.advance_dictionary_revision(session, live, vector)

    async def restore_previous():
        """Restore the named predecessor and retain the displaced edition in one exchange."""
        await _move_tables(session, live, displaced, live_names)
        await _move_tables(session, retained, live, previous_names)
        await session.execute(text(f"DROP SCHEMA {native._quoted(retained)} RESTRICT"))

    await storage.run_cutover(session, ((live, live_names), (retained, previous_names)), restore_previous)
    return displaced
