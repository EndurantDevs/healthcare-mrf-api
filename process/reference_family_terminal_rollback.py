# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Restore terminal archive dictionaries and their companion tables in a single transaction."""

from dataclasses import dataclass
from uuid import UUID, uuid4

from sqlalchemy import text

from db.models import CodeCatalog, CodeCrosswalk

_DICTIONARY = (CodeCatalog.__tablename__, CodeCrosswalk.__tablename__)


@dataclass(frozen=True)
class TerminalArchiveRollback:
    """Portable rollback inputs for an archive published under the installed logical generation controls."""

    live_schema: str
    previous_companions: tuple[str, ...]
    dictionary_generations: dict


async def require_managed_generations(session, candidate, policy):
    """Refuse protected archive publication on targets missing either normal generation migration."""
    from process import reference_family_archive as native

    if policy.companion_owner is not None and (
        not candidate.generations
        or await native._relation_oid(session, policy.schema, "catalog_writer_generation") is None
    ):
        raise native.ReferenceFamilyArchiveError(
            "protected archive publication requires installed dictionary and companion generations"
        )


async def publish_with_rollback(session, candidate, installed, published, families, swap_companions):
    """Include the exact logical revisions from a protected activation in its rollback receipt."""
    from process.shared_catalog_writer import activate_catalog_copy

    if published is None:
        retained = await activate_catalog_copy(
            session, candidate, extra_families=families, swap_companions=swap_companions
        )
        return retained, None
    published_by_family = {}

    async def record_revision(vector):
        """Keep the advanced dictionary revisions for the completed publication."""
        published_by_family.update(vector)

    retained = await activate_catalog_copy(
        session, candidate, extra_families=families, swap_companions=swap_companions, record_revision=record_revision
    )
    return retained, TerminalArchiveRollback(candidate.live_schema, installed, published_by_family)


async def _dictionary_current(session, rollback):
    from process import reference_family_archive as native
    from process import scoped_catalog_named_generation as generations

    if not rollback.dictionary_generations:
        raise native.ReferenceFamilyArchiveError("archive dictionary generation is unavailable")
    family = next(iter(rollback.dictionary_generations))
    generations_by_family = await generations.read_generations(
        session, rollback.live_schema, importer=family, lock=True
    )
    if generations_by_family != rollback.dictionary_generations:
        raise native.ReferenceFamilyArchiveError("archive dictionary generation changed")
    return generations_by_family


def _retained_schema(name):
    from process import reference_family_archive as native

    if not isinstance(name, str) or not name.startswith(native._PREDECESSOR_PREFIX):
        raise native.ReferenceFamilyArchiveError("archive predecessor name is invalid")
    suffix = name.removeprefix(native._PREDECESSOR_PREFIX)
    if len(suffix) != 32 or native.reference_family_predecessor_schema(UUID(hex=suffix)) != name:
        raise native.ReferenceFamilyArchiveError("archive predecessor name is invalid")
    return name


async def _prepare_predecessors(session, activation, spec, rollback):
    from process import reference_family_archive as native
    from process.shared_catalog_writer import avoid_index_name_conflicts

    dictionary = _retained_schema(activation.dictionary_predecessor_schema)
    previous = rollback.previous_companions
    if len(set(previous)) != len(previous) or not set(previous) <= set(spec.table_names):
        raise native.ReferenceFamilyArchiveError("archive predecessor tables differ")
    families = [(dictionary, _DICTIONARY)]
    if previous:
        companion = _retained_schema(activation.predecessor_schema_name)
        if companion == dictionary:
            raise native.ReferenceFamilyArchiveError("archive predecessor schemas overlap")
        families.append((companion, previous))
    for schema, names in families:
        await native._lock_family(session, schema, tuple(sorted(names)), "SHARE", nowait=True)
        await avoid_index_name_conflicts(session, schema, rollback.live_schema, names)
    return families


async def grant_retained_usage(session, schema, policy, importer):
    """Permit existing readers to resolve names in the retained namespace."""
    from process import reference_family_archive as native
    from process.procedure_taxonomy_signals import procedure_taxonomy_publisher_role

    readers = list(policy.reader_roles)
    taxonomy = procedure_taxonomy_publisher_role(policy.schema) if importer == "claims-pricing" else None
    if taxonomy and taxonomy not in readers:
        readers.append(taxonomy)
    if readers:
        roles = ", ".join(native._quoted(reader) for reader in readers)
        await session.execute(text(f"GRANT USAGE ON SCHEMA {native._quoted(schema)} TO {roles}"))


async def rollback_terminal_archive(session, activation, *, catalog_publication):
    """Restore a named manual archive predecessor, rejecting intervening dictionary or companion changes."""
    from process import reference_family_archive as native
    from process import scoped_catalog_named_storage as storage
    from process.procedure_taxonomy_signals import mark_procedure_taxonomy_inputs_changed
    from process.shared_catalog_writer import advance_dictionary_revision
    from process.shared_catalog_writer_publication import _move_tables, _set_companion_generation

    native._require_transaction(session)
    rollback = activation.terminal_rollback
    if not isinstance(rollback, TerminalArchiveRollback) or activation.published_companion_generation is None:
        raise native.ReferenceFamilyArchiveError("archive has no managed rollback generation")
    if rollback.live_schema != catalog_publication.schema:
        raise native.ReferenceFamilyArchiveError("archive rollback destination differs")
    if activation.importer_id not in native.TERMINAL_CAPTURE_IMPORTERS:
        raise native.ReferenceFamilyArchiveError("archive rollback family differs")
    spec = native.reference_family_receive_spec(activation.importer_id)
    vector = await _dictionary_current(session, rollback)
    await _set_companion_generation(
        session,
        rollback.live_schema,
        spec.importer_id,
        activation.published_companion_generation,
        activation.previous_companion_generation,
    )
    before = await _prepare_predecessors(session, activation, spec, rollback)
    live = rollback.live_schema
    names = (*_DICTIONARY, *spec.table_names)
    parked = native.reference_family_predecessor_schema(uuid4())
    await native.create_model_family_predecessor_schema(session, spec.importer_id, parked)
    await grant_retained_usage(session, parked, catalog_publication, spec.importer_id)
    await advance_dictionary_revision(session, live, vector)
    if spec.importer_id == "claims-pricing":
        await mark_procedure_taxonomy_inputs_changed(live, lambda statement: session.execute(text(statement)))

    async def restore():
        """Move each previously verified table using its original serving name."""
        await _move_tables(session, live, parked, names)
        for schema, restored_names in before:
            await _move_tables(session, schema, live, restored_names)
            await session.execute(text(f"DROP SCHEMA {native._quoted(schema)} RESTRICT"))

    await storage.run_cutover(session, ((live, names), *before), restore)
    return parked
