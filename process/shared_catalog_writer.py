# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Prepare a private shared dictionary copy and switch it in the caller's publication transaction."""

import asyncio
from dataclasses import dataclass
from uuid import uuid4

from sqlalchemy import text

from db.models import CodeCatalog, CodeCrosswalk, CodeRelationship, CodeSynonym
from process import reference_family_archive as native
from process import scoped_catalog_named_generation as generations
from process import scoped_catalog_named_storage as storage
from process.reference_family_composition import _is_model_projection_equal
from process.scoped_catalog_binding import catalog_projection_model
from process.scoped_catalog_publication import contributions, require_preserved_catalog_schema


@dataclass(frozen=True)
class PreparedCatalogCopy:
    schema: str
    retained_schema: str
    live_schema: str
    models: tuple
    settings: object
    generations: dict

    @property
    def active_sources(self):
        """Producer slices already published in the dictionary."""
        return tuple(name for name, row in self.generations.items() if row["origin_generation"] is not None)


async def prepare_catalog_copy(session, live_schema, models, settings, source_copy, *, identifier=None):
    """Pin the live dictionary for concurrent reads while building independent writable heaps."""
    models = tuple(models)
    if (
        settings.schema != live_schema
        or not isinstance(source_copy, native.ReferenceFamilySourceCopy)
        or CodeCatalog not in models
        or len(set(models)) != len(models)
        or not set(models) <= {CodeCatalog, CodeCrosswalk, CodeSynonym, CodeRelationship}
    ):
        raise ValueError("shared catalog publication scope differs")
    generations_by_importer = {}
    for importer, table in generations.TABLES.items():
        if await native._relation_oid(session, live_schema, table) is not None:
            generations_by_importer = await generations.read_generations(
                session, live_schema, importer=importer, lock=True
            )
            break
    await storage.require_tables(session, live_schema, models, lock="SHARE")
    await generations.validate_published_content(session, live_schema, generations_by_importer)
    identifier = identifier or uuid4()
    schema = await storage.create_stage(session, live_schema, models, identifier)
    retained = native.reference_family_predecessor_schema(identifier)
    remaining = source_copy.max_bytes
    deadline = asyncio.get_running_loop().time() + source_copy.timeout
    for model in models:
        projected = await catalog_projection_model(session, live_schema, model)
        table_name = model.__tablename__
        fields = tuple(projected.__table__.columns.keys())
        columns = ", ".join(native._quoted(field) for field in fields)
        live = storage.qualified(live_schema, table_name)
        remaining = await native._copy_source_projection(
            session, source_copy, text(f"SELECT {columns} FROM {live}"), schema, table_name, fields, remaining, deadline
        )
    await storage.complete_stage(session, schema, models, preserve_from=live_schema)
    for model in models:
        projected = await catalog_projection_model(session, live_schema, model)
        table_name = model.__tablename__
        if not await _is_model_projection_equal(
            session, projected, storage.qualified(live_schema, table_name), storage.qualified(schema, table_name), {}
        ):
            raise RuntimeError("shared catalog private copy differs")
    return PreparedCatalogCopy(schema, retained, live_schema, models, settings, generations_by_importer)


async def avoid_index_name_conflicts(session, source_schema, live_schema, names):
    """Rename private indexes whose destination names belong to other retained tables."""
    conflicts = await session.scalars(
        text(
            "SELECT format('%I.%I', n.nspname, idx.relname) FROM pg_class idx JOIN pg_namespace n ON n.oid=idx.relnamespace "
            "JOIN pg_index ix ON ix.indexrelid=idx.oid JOIN pg_class src ON src.oid=ix.indrelid "
            "JOIN pg_namespace dest ON dest.nspname=:live JOIN pg_class taken "
            "ON taken.relnamespace=dest.oid AND taken.relname=idx.relname "
            "WHERE n.nspname=:source AND src.relname=ANY(CAST(:names AS text[])) AND NOT EXISTS ("
            "SELECT FROM pg_index oi JOIN pg_class outgoing ON outgoing.oid=oi.indrelid "
            "WHERE oi.indexrelid=taken.oid AND outgoing.relnamespace=dest.oid "
            "AND outgoing.relname=ANY(CAST(:names AS text[]))) ORDER BY idx.relname"
        ),
        {"source": source_schema, "live": live_schema, "names": list(names)},
    )
    for qualified_index in conflicts:
        replacement = "catalog_idx_" + uuid4().hex
        await session.execute(text(f"ALTER INDEX {qualified_index} RENAME TO {native._quoted(replacement)}"))


async def _preserve_published_sources(session, candidate):
    """Keep installed CodeSets and MS-DRG source rows unchanged across other producers' edits."""
    for importer in candidate.active_sources:
        for rule in contributions(importer):
            if rule.model_type not in candidate.models:
                continue
            model = await catalog_projection_model(session, candidate.live_schema, rule.model_type)
            name = model.__tablename__
            predicate = " WHERE source=ANY(CAST(:sources AS text[]))"
            source = storage.qualified(candidate.live_schema, name)
            private = storage.qualified(candidate.schema, name)
            if not await _is_model_projection_equal(
                session,
                model,
                f"(SELECT * FROM {source}{predicate})",
                f"(SELECT * FROM {private}{predicate})",
                {"sources": list(rule.source_values)},
            ):
                raise RuntimeError("shared writer changed published catalog source data")


async def finish_catalog_copy(session, candidate):
    """Validate modeled structure and preserve reader grants before requesting any exclusive live locks."""
    await _preserve_published_sources(session, candidate)
    await avoid_index_name_conflicts(
        session, candidate.schema, candidate.live_schema, [model.__tablename__ for model in candidate.models]
    )
    live_address_by_name = dict(await storage.require_tables(session, candidate.live_schema, candidate.models))
    prepared_pairs = await storage.require_tables(session, candidate.schema, candidate.models)
    for name, address in prepared_pairs:
        await require_preserved_catalog_schema(
            session, (candidate.live_schema, live_address_by_name[name]), (candidate.schema, address)
        )
    await storage.protect_tables(session, candidate.schema, candidate.models, candidate.settings, candidate=True)
    retained = native._quoted(candidate.retained_schema)
    await session.execute(
        text(f"CREATE SCHEMA {retained} AUTHORIZATION {native._quoted(candidate.settings.owner_role)}")
    )
    await session.execute(text(f"REVOKE ALL ON SCHEMA {retained} FROM PUBLIC"))
    for reader in candidate.settings.reader_roles:
        await session.execute(text(f"GRANT USAGE ON SCHEMA {retained} TO {native._quoted(reader)}"))


async def advance_dictionary_revision(session, schema, vector):
    """Advance the local serving revision while preserving every producer's origin."""
    if not vector:
        return {}
    importer = next(iter(vector))
    previous = vector[importer]["local_generation"]
    generation = await session.scalar(
        text(
            f"UPDATE {storage.qualified(schema, generations.TABLES[importer])} "
            "SET local_generation=local_generation+1 WHERE id=1 AND local_generation=:previous RETURNING local_generation"
        ),
        {"previous": previous},
    )
    if generation != previous + 1:
        raise RuntimeError("shared dictionary revision changed")
    return {**vector, importer: {**vector[importer], "local_generation": generation}}


async def activate_catalog_copy(session, candidate, *, extra_families=(), swap_companions=None, record_revision=None):
    """Exchange names only after all candidate and companion verification in the same transaction."""
    names = tuple(model.__tablename__ for model in candidate.models)
    published = await advance_dictionary_revision(session, candidate.live_schema, candidate.generations)
    if record_revision is not None:
        await record_revision(published)

    async def exchange():
        """Move only fully prepared tables while the names are locked."""
        await storage.swap_tables(session, candidate.live_schema, candidate.schema, candidate.retained_schema, names)
        if swap_companions is not None:
            await swap_companions()
        await session.execute(text(f"DROP SCHEMA {native._quoted(candidate.schema)} RESTRICT"))
        return candidate.retained_schema

    return await storage.run_cutover(session, ((candidate.live_schema, names), *extra_families), exchange)
