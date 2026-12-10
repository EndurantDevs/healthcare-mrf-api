# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Prepare source-owned inputs under stable names before the protected catalog swap."""

import os

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from db import models
from process import reference_family_archive as native
from process import scoped_catalog_named_storage as storage
from process import shared_catalog_writer_handoff as handoffs

CLAIMS = (
    models.PricingProvider,
    models.PricingProcedure,
    models.PricingProviderProcedure,
    models.PricingProviderProcedureLocation,
    models.PricingProviderProcedureCostProfile,
    models.PricingProcedurePeerStats,
    models.PricingProcedureGeoBenchmark,
)
DRUG = (models.PricingPrescription, models.PricingProviderPrescription, models.PricingProviderPrescriptionAutocomplete)
CLINICAL = (models.ClinicalArea, models.ClinicalAreaCondition, models.ClinicalAreaTreatment)
DICTIONARY = (models.CodeCatalog, models.CodeCrosswalk)
CLINICAL_DICTIONARY = (*DICTIONARY, models.CodeSynonym, models.CodeRelationship)


def companion_models(importer):
    """Return all serving heaps published together by this source."""
    if importer in {"claims-pricing", "claims-procedures"}:
        return CLAIMS
    if importer == "drug-claims":
        return DRUG
    if importer == "clinical-reference":
        return CLINICAL
    raise ValueError("catalog writer is unsupported")


def start_options(importer, run_id, test_mode):
    """Keep new managed loads entirely in their own working schema."""
    if not is_enabled():
        return {}
    handoffs.require_complete_input(test_mode)
    return {"schema": working_schema(importer, run_id)}


def working_schema(importer, run_id):
    """Derive a private loading namespace from the durable source run."""
    return "catalog_load_" + handoffs.dataset_id(handoffs.family(importer), run_id).hex


def serving_schema():
    """Return the configured home of the live dictionary and its run records."""
    return os.environ.get("HLTHPRT_DB_SCHEMA") or os.environ.get("DB_SCHEMA") or "mrf"


async def begin_input(session, schema, run):
    """Create the private namespace for this specific source run."""
    target = handoffs.input_schema(run["importer"], run["run_id"])
    home = native._quoted(target)
    await session.execute(text(f"CREATE SCHEMA {home}"))
    await session.execute(text(f"REVOKE ALL ON SCHEMA {home} FROM PUBLIC"))
    if run["importer"] == "drug-claims":
        for model in DICTIONARY:
            name = model.__tablename__
            await session.execute(
                text(
                    f"CREATE TABLE {storage.qualified(target, name)} "
                    f"(LIKE {storage.qualified(schema, name)} INCLUDING ALL)"
                )
            )
        await session.execute(
            text(
                f"ALTER TABLE {storage.qualified(target, 'code_catalog')} "
                "ADD COLUMN replace_short_description boolean NOT NULL DEFAULT TRUE"
            )
        )
    return target


async def move_input(session, source, target, stage_by_model):
    """Move the private heaps with their indexes; large claims tables are never recopied."""
    for model, stage in stage_by_model.items():
        name = stage.__tablename__
        await session.execute(
            text(f"ALTER TABLE {storage.qualified(source, name)} SET SCHEMA {native._quoted(target)}")
        )
        await session.execute(
            text(f"ALTER TABLE {storage.qualified(target, name)} RENAME TO {native._quoted(model.__tablename__)}")
        )
        await _rename_indexes(session, target, model, stage)


async def _rename_indexes(session, target, model, stage):
    from process.provider_quality_parts.table_helpers import _index_name_for_table

    final = model.__tablename__
    initial = stage.__tablename__
    indexes = [(initial + "_idx_primary", final + "_idx_primary")]
    for item in (
        *(getattr(model, "__my_initial_indexes__", ()) or ()),
        *(getattr(model, "__my_additional_indexes__", ()) or ()),
    ):
        elements = item.get("index_elements")
        if not elements:
            continue
        name = item.get("name") or f"{final}_{'_'.join(elements)}_idx"
        if model in CLINICAL or model in CLINICAL_DICTIONARY:
            from process.clinical_reference_publication import _stage_index_name

            stem = item.get("name") or "_".join(elements)
            old, new = _stage_index_name(initial, stem), _stage_index_name(final, stem)
        else:
            old, new = f"{initial}_{item.get('staging_name') or name}", name
        indexes.append((old, new))
    for old, new in indexes:
        old = _index_name_for_table(initial, old) if model in CLAIMS else old
        # PostgreSQL may have truncated an identifier supplied by a legacy stage builder.
        if old != new:
            await session.execute(
                text(f"ALTER INDEX IF EXISTS {storage.qualified(target, old)} RENAME TO {native._quoted(new)}")
            )


async def grant_input_to_publisher(session, schema, names):
    """The dedicated role owns prepared inputs. Published tables use a separate owner."""
    role = native._quoted(os.environ["HLTHPRT_SHARED_CATALOG_INPUT_OWNER"])
    await session.execute(text(f"ALTER SCHEMA {native._quoted(schema)} OWNER TO {role}"))
    for name in names:
        await session.execute(text(f"ALTER TABLE {storage.qualified(schema, name)} OWNER TO {role}"))


def is_enabled():
    """Use a protected continuation when the input owner is configured."""
    return "HLTHPRT_SHARED_CATALOG_INPUT_OWNER" in os.environ


async def prior_result(database, schema, run_id, allowed_importers, *, attempt=None):
    """Replay a previously prepared writer handoff when present."""
    if not is_enabled() or not run_id:
        return None
    async with database.transaction() as session:
        row = await handoffs.current_run(session, schema, run_id)
        if row["importer"] not in allowed_importers:
            raise ValueError("catalog acquisition producer differs")
        stored = (row["metrics"] or {}).get(handoffs.METRIC)
        if stored is None:
            return None
        handoffs.validate_run(row, stored)
        handoffs.require_attempt(stored, attempt)
        return {**stored["metrics"], "status": row["status"], handoffs.METRIC: stored}


async def prior_split_result(database, task, allowed_importers):
    """Recover a committed split handoff before reopening a cleaned workspace."""
    if is_enabled():
        handoffs.require_complete_input(task.get("test_mode", False))
    return await prior_result(database, serving_schema(), task.get("run_id"), allowed_importers)


async def _prepare_locked_input(session, schema, run_id, allowed_importers, stages, prepare, attempt, source_schema):
    """Move and register the run's candidate in a single transaction."""
    source_run = await handoffs.current_run(session, schema, run_id)
    if source_run["importer"] not in allowed_importers:
        raise RuntimeError("catalog input importer differs")
    existing = (source_run["metrics"] or {}).get(handoffs.METRIC)
    if existing is not None:
        handoffs.validate_run(source_run, existing)
        handoffs.require_attempt(existing, attempt)
        return {**existing["metrics"], "status": source_run["status"], handoffs.METRIC: existing}
    if source_run["finished_at"] is not None or source_run["status"] not in {"running", "finalizing"}:
        raise RuntimeError("catalog input run is not active")
    handoffs.require_complete_input(source_run["params"].get("test_mode", False))
    source_schema = source_schema or schema
    if source_schema not in {schema, working_schema(source_run["importer"], run_id)}:
        raise ValueError("catalog input working schema differs")
    input_schema = await begin_input(session, schema, source_run)
    metrics = await prepare(session, input_schema)
    await move_input(session, source_schema, input_schema, stages)
    if source_schema != schema:
        await session.execute(text(f"DROP SCHEMA {native._quoted(source_schema)} RESTRICT"))
    names = [model.__tablename__ for model in stages]
    if source_run["importer"] == "drug-claims":
        names.extend(model.__tablename__ for model in DICTIONARY)
    await grant_input_to_publisher(session, input_schema, names)
    current = await handoffs.current_run(session, schema, run_id, lock=True)
    if any(current[key] != source_run[key] for key in ("run_id", "importer", "params", "node_id")):
        raise RuntimeError("catalog acquisition changed during preparation")
    handoff = await handoffs.store_prepared(session, schema, current, metrics, context=attempt)
    return {**metrics, "status": "finalizing", handoffs.METRIC: handoff}


async def prepare_source(
    database, schema, run_id, allowed_importers, stages, prepare, *, context=None, source_schema=None
):
    """Recover a committed handoff if the connection loses the commit response."""
    from process.scoped_catalog_handoff import _reconcile_catalog_handoff
    from process.scoped_catalog_named_publication import attempt_from_context

    attempt = attempt_from_context(context) if context is not None else None
    prepared = None
    try:
        async with database.transaction() as session:
            prepared = await _prepare_locked_input(
                session, schema, run_id, allowed_importers, stages, prepare, attempt, source_schema
            )
    except BaseException as error:
        if prepared is None:
            # Concurrent CREATE SCHEMA can report either duplicate_schema or a unique index collision.
            if isinstance(error, DBAPIError) and getattr(error.orig, "sqlstate", None) in {"42P06", "23505"}:
                replay = await prior_result(database, schema, run_id, allowed_importers, attempt=attempt)
                if replay is not None:
                    return replay
            raise
        try:
            committed = await _reconcile_catalog_handoff(database, prepared[handoffs.METRIC])
        except BaseException:
            if context is not None:
                context.setdefault("context", {})["scoped_catalog_commit_unknown"] = True
            raise
        if not committed:
            raise
    return prepared
