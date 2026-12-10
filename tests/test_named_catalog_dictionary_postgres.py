# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Named publications preserve dictionary effect CAS under native publisher grants."""

from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from uuid import uuid4

import pytest
from sqlalchemy import MetaData, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import async_sessionmaker

from db.models import CodeCrosswalk
from process import code_sets_result_archive as codes
from process import ms_drg_result_generation as drg
from process import reference_family_archive as native
from process import reference_family_dictionary as dictionary
from process import scoped_catalog_binding as binding
from process import scoped_catalog_handoff as handoff
from process import scoped_catalog_named_storage as storage
from process.scoped_catalog_publisher import run_publisher
from tests.scoped_catalog_native_fixture import archive_dictionary_options
from tests.test_named_scoped_catalog_postgres import _attempt, _prepare, _resources


async def _prepare_effects(actors, schema):
    """Capture actual key images before the named catalog replacement."""
    incoming = "dictionary_" + uuid4().hex
    previous = "dictionary_" + uuid4().hex
    async with actors.publisher.begin() as session:
        await session.execute(text(f'SET LOCAL ROLE "{actors.roles["owner"]}"'))
        connection = await session.connection()
        metadata = MetaData()
        CodeCrosswalk.__table__.to_metadata(metadata, schema=schema)
        await connection.run_sync(metadata.create_all)
        await session.execute(text(f'GRANT SELECT ON "{schema}".code_crosswalk TO "{actors.roles["builder"]}"'))
        for stage in (incoming, previous):
            await session.execute(text(f'CREATE SCHEMA "{stage}"'))
            metadata = MetaData()
            for model in (*dictionary._DRUG_SCOPED_MODELS, *dictionary._DRUG_EFFECT_MODELS):
                model.__table__.to_metadata(metadata, schema=stage)
            await connection.run_sync(metadata.create_all)
        await session.execute(
            text(
                f'INSERT INTO "{incoming}".drug_claims_code_catalog (code_system,code,source,display_name) '
                "VALUES ('HP_RX_CODE','synthetic','synthetic-drug','Example')"
            )
        )
        await session.execute(
            text(
                f'INSERT INTO "{incoming}".drug_claims_code_crosswalk '
                "(from_system,from_code,to_system,to_code,source) "
                "VALUES ('HP_RX_CODE','synthetic','NDC','123','synthetic-drug')"
            )
        )
        for mirror, effect in zip(dictionary._DRUG_SCOPED_MODELS, dictionary._DRUG_EFFECT_MODELS, strict=True):
            await dictionary._capture_dictionary_effect_table(session, incoming, schema, mirror, effect, False)
    return incoming, previous


async def _copy_crosswalk(actors, schema):
    """Copy a real named table while preserving every frozen effect receipt byte."""
    async with actors.publisher.begin() as session:
        await session.execute(text(f'SET LOCAL ROLE "{actors.roles["owner"]}"'))
        await session.execute(
            text(f'CREATE TABLE "{schema}".crosswalk_copy (LIKE "{schema}".code_crosswalk INCLUDING ALL)')
        )
        await session.execute(text(f'INSERT INTO "{schema}".crosswalk_copy SELECT * FROM "{schema}".code_crosswalk'))
        await session.execute(text(f'ALTER TABLE "{schema}".code_crosswalk RENAME TO crosswalk_original'))
        await session.execute(text(f'ALTER TABLE "{schema}".crosswalk_copy RENAME TO code_crosswalk'))
        await session.execute(text(f'GRANT SELECT ON "{schema}".code_crosswalk TO "{actors.roles["builder"]}"'))


async def _effect_receipts(session, schema):
    return tuple(
        [
            await session.scalar(
                text(f'SELECT jsonb_agg(to_jsonb(effect)) FROM "{schema}"."{model.__tablename__}" effect')
            )
            for model in dictionary._DRUG_EFFECT_MODELS
        ]
    )


async def _generation(session, schema, importer):
    if importer == "code-sets":
        return await codes.read_generation(session, schema)
    return await drg.read_current_generation(session, schema)


async def _legacy_receipt(session, schema, importer):
    """Represent copied historical IDs without changing semantic wire fields."""
    if importer == "code-sets":
        await session.execute(text(f'UPDATE "{schema}".code_sets_result_generation SET code_catalog_oid=999'))
    else:
        receipt = (await _generation(session, schema, importer))["receipt"]
        for index, table in enumerate(receipt["tables"]):
            table["relation_oid"] = 999 + index
        await session.execute(
            text(f'UPDATE "{schema}".ms_drg_result_generation SET receipt=CAST(:receipt AS jsonb)'),
            {"receipt": json.dumps(receipt)},
        )


async def _assert_native_readers(actors, schema, importer, expected):
    async with actors.builder.begin() as session:
        if importer == "code-sets":
            oid = await native._relation_oid(session, schema, "code_catalog")
            observed = await binding.require_code_sets_binding(
                session,
                schema,
                expected,
                schema_sha256=codes._schema_digest(await codes._column_signature(session, oid)),
            )
        else:
            observed = await binding.require_ms_drg_binding(session, schema, expected)
        assert observed == expected
        with pytest.raises(DBAPIError):
            async with session.begin_nested():
                await session.execute(text(f'DELETE FROM "{schema}".code_catalog'))
    async with actors.publisher.begin() as session:
        rebind = binding.rebind_code_sets_generation if importer == "code-sets" else binding.rebind_ms_drg_generation
        assert await rebind(session, schema, expected) == expected
        assert await _generation(session, schema, importer) == expected


async def _assert_source_refusals(actors, schema, importer):
    mutations = (
        f"""UPDATE "{schema}".code_catalog SET display_name='changed' WHERE code_system<>'OTHER'""",
        f'ALTER TABLE "{schema}".code_catalog ADD COLUMN unexpected TEXT',
        f'DROP TABLE "{schema}".code_relationship',
        f'UPDATE "{schema}".{codes.TABLE if importer == "code-sets" else drg.TABLE} SET origin_generation=NULL',
    )
    # Simulate externally damaged storage, then validate as the real publisher.
    async with async_sessionmaker(actors.engine).begin() as session:
        oid = await native._relation_oid(session, schema, "code_catalog")
        for statement in mutations:
            with pytest.raises(
                RuntimeError, match="content changed|result changed|columns differ|incomplete|authority"
            ):
                async with session.begin_nested():
                    await session.execute(text(statement))
                    await session.execute(text(f'SET LOCAL ROLE "{actors.roles["publisher"]}"'))
                    await binding.require_current_catalog_rebinding(session, schema, oid)


async def _assert_writer_cannot_change_published_source(actors, schema, importer):
    from db.models import CodeCatalog
    from process.shared_catalog_writer import finish_catalog_copy, prepare_catalog_copy

    options = archive_dictionary_options(schema, actors.roles["owner"], actors.roles["builder"])
    async with actors.publisher.begin() as session:
        with pytest.raises(RuntimeError, match="changed published catalog source data"):
            async with session.begin_nested():
                candidate = await prepare_catalog_copy(
                    session, schema, (CodeCatalog,), options["catalog_publication"], options["source_copy"]
                )
                await session.execute(
                    text(
                        f'UPDATE "{candidate.schema}".code_catalog SET display_name=:changed WHERE code_system=:system'
                    ),
                    {"changed": "changed", "system": "POS" if importer == "code-sets" else "MS_DRG"},
                )
                await finish_catalog_copy(session, candidate)


async def _assert_effect_refusals(actors, schema, incoming, previous):
    options_by_field = dict(
        incoming_schema=incoming,
        current_schema=previous,
        destination_schema=schema,
        **archive_dictionary_options(schema, actors.roles["owner"], actors.roles["builder"]),
    )
    # Seed conflicts as the administrator; the publisher must still reject them.
    async with async_sessionmaker(actors.engine).begin() as session:
        with pytest.raises(native.ReferenceFamilyArchiveError, match="destination changed"):
            async with session.begin_nested():
                await session.execute(
                    text(
                        f'INSERT INTO "{schema}".code_crosswalk '
                        "(from_system,from_code,to_system,to_code,source) "
                        "VALUES ('HP_RX_CODE','synthetic','NDC','123','conflicting')"
                    )
                )
                await session.execute(text(f'SET LOCAL ROLE "{actors.roles["publisher"]}"'))
                await dictionary.apply_reference_dictionary_effects(session, **options_by_field)
        with pytest.raises(native.ReferenceFamilyArchiveError, match="destination changed"):
            async with session.begin_nested():
                await session.execute(
                    text(
                        f'INSERT INTO "{schema}".code_catalog (code_system,code,source) '
                        "VALUES ('HP_RX_CODE','synthetic','conflicting')"
                    )
                )
                await session.execute(text(f'SET LOCAL ROLE "{actors.roles["publisher"]}"'))
                await dictionary.apply_reference_dictionary_effects(session, **options_by_field)
    with pytest.raises(asyncio.CancelledError):
        async with actors.publisher.begin() as session:
            await dictionary.apply_reference_dictionary_effects(session, **options_by_field)
            raise asyncio.CancelledError
    async with actors.builder.begin() as session:
        assert await session.scalar(text(f'SELECT count(*) FROM "{schema}".code_crosswalk')) == 0
        assert (
            await session.scalar(text(f"SELECT count(*) FROM \"{schema}\".code_catalog WHERE code_system='HP_RX_CODE'"))
            == 0
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("importer", ["code-sets", "ms-drg"])
@pytest.mark.parametrize("legacy", [False, True])
async def test_named_catalog_dictionary_continuation_preserves_generation_and_native_acl(monkeypatch, importer, legacy):
    async with _resources(monkeypatch) as (actors, settings):
        schema = settings.schema
        incoming, previous = await _prepare_effects(actors, schema)
        await _copy_crosswalk(actors, schema)
        candidate = (await _prepare(actors, schema, importer))[handoff.METRIC]
        assert (await run_publisher(settings, _attempt(candidate)))["status"] == "succeeded"
        async with actors.publisher.begin() as session:
            assert not await session.scalar(text("SELECT rolsuper FROM pg_roles WHERE rolname=current_user"))
            if legacy:
                await _legacy_receipt(session, schema, importer)
            expected = await _generation(session, schema, importer)
            original = await storage.table_receipts(session, schema, storage.MODELS)
            original_effects = await _effect_receipts(session, incoming)
        await _assert_native_readers(actors, schema, importer, expected)
        await _assert_source_refusals(actors, schema, importer)
        await _assert_effect_refusals(actors, schema, incoming, previous)
        await _assert_writer_cannot_change_published_source(actors, schema, importer)
        async with actors.publisher.begin() as session:
            await dictionary.apply_reference_dictionary_effects(
                session,
                incoming_schema=incoming,
                current_schema=previous,
                destination_schema=schema,
                **archive_dictionary_options(schema, actors.roles["owner"], actors.roles["builder"]),
            )
        async with actors.builder.begin() as session:
            assert await session.scalar(text(f'SELECT count(*) FROM "{schema}".code_crosswalk')) == 1
            assert (
                await session.scalar(
                    text(f"SELECT display_name FROM \"{schema}\".code_catalog WHERE code_system='HP_RX_CODE'")
                )
                == "Example"
            )
            current_revision = (
                replace(expected, local_generation=expected.local_generation + 1)
                if importer == "code-sets"
                else expected
            )
            assert await _generation(session, schema, importer) == current_revision
        async with actors.publisher.begin() as session:
            await dictionary.apply_reference_dictionary_effects(
                session,
                incoming_schema=previous,
                current_schema=incoming,
                destination_schema=schema,
                rollback=True,
                **archive_dictionary_options(schema, actors.roles["owner"], actors.roles["builder"]),
            )
            assert await storage.table_receipts(session, schema, storage.MODELS) == original
            assert await _effect_receipts(session, incoming) == original_effects
            expected_revision = (
                replace(expected, local_generation=expected.local_generation + 2)
                if importer == "code-sets"
                else expected
            )
            assert await _generation(session, schema, importer) == expected_revision
            assert await session.scalar(text(f'SELECT count(*) FROM "{schema}".code_crosswalk')) == 0


async def _reject_intervening_companion_import(session, schema, activation_by_field):
    changed = str(uuid4())
    try:
        async with session.begin_nested():
            await session.execute(
                text(f'UPDATE "{schema}".catalog_writer_generation SET generation=CAST(:changed AS uuid)'),
                {"changed": changed},
            )
            await native.activate_validated_reference_family_stage(session, **activation_by_field)
    except RuntimeError as error:
        assert "another publication replaced the companion generation" in str(error)
    else:
        pytest.fail("stale terminal archive changed the active companion family")


async def _activate_archive(session, schema, options, importer, system):
    """Apply a real package after confirming that a newer companion generation refuses it."""
    from tests.test_reference_family_archive_postgres import _restore_dictionary_family

    ownership, manifest, _ = await _restore_dictionary_family(session, importer, system)
    profile = native.reference_family_profile_contract(manifest)
    validation = await native.prepare_reference_family_activation(
        session, ownership=ownership, manifest=manifest, package_id="b" * 64, profile_contract=profile
    )
    for name in native.reference_family_receive_spec(importer).table_names:
        await session.execute(
            text(f'CREATE TABLE "{schema}"."{name}" (LIKE "{ownership.schema_name}"."{name}" INCLUDING ALL)')
        )
        await session.execute(
            text(f'GRANT SELECT ON "{schema}"."{name}" TO "{options["catalog_publication"].reader_roles[0]}"')
        )
    previous = await native.capture_reference_family_incumbent(session, importer_id=importer, schema_name=schema)
    activation_by_field = dict(
        ownership=ownership,
        manifest=manifest,
        expected_incumbent=previous,
        validation_receipt=validation,
        cutover=native.ReferenceFamilyCutoverAuthority("b" * 64, profile, "manual", stage_read_only=True, **options),
    )
    await _reject_intervening_companion_import(session, schema, activation_by_field)
    activation = await native.activate_validated_reference_family_stage(session, **activation_by_field)
    assert activation.previous_companion_generation is None
    assert activation.published_companion_generation == str(ownership.dataset_id)
    assert await session.scalar(
        text(f'SELECT generation::text FROM "{schema}".catalog_writer_generation WHERE importer=:importer'),
        {"importer": importer},
    ) == str(ownership.dataset_id)
    return activation


async def verify_claims_archive_exchange(monkeypatch):
    """Restore the shared dictionary and grant only the two claims inputs to the taxonomy reader."""

    from tests.catalog_writer_publication_cases import _install_slot

    async with _resources(monkeypatch, separate_writer_owners=True) as (actors, settings):
        schema = settings.schema
        await _install_slot(actors, schema)
        await _prepare_effects(actors, schema)
        options = archive_dictionary_options(schema, actors.roles["owner"], actors.roles["builder"])
        options["catalog_publication"] = replace(
            options["catalog_publication"], companion_owner=actors.roles["companion_owner"]
        )
        taxonomy_reader = actors.roles["input_owner"]
        monkeypatch.setenv("HLTHPRT_PRICING_TAXONOMY_PUBLICATION_SCHEMA", schema)
        monkeypatch.setenv("HLTHPRT_PRICING_TAXONOMY_PUBLISHER_ROLE", taxonomy_reader)
        state = f'"{schema}_control".procedure_taxonomy_publication'
        async with actors.engine.begin() as admin:
            await admin.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
        async with actors.publisher.begin() as session:
            await session.execute(text(f'CREATE SCHEMA "{schema}_control"'))
            await session.execute(text(f"CREATE TABLE {state} (singleton boolean PRIMARY KEY, input_revision bigint)"))
            await session.execute(text(f"INSERT INTO {state} VALUES (true,0)"))
            await session.execute(text(f'GRANT USAGE ON SCHEMA "{schema}" TO "{taxonomy_reader}"'))
            activation = await _activate_archive(session, schema, options, "claims-pricing", "CPT")
            assert await session.scalar(text(f"SELECT input_revision FROM {state} WHERE singleton")) == 1
            await session.execute(text(f'SET LOCAL ROLE "{taxonomy_reader}"'))
            for name in ("pricing_provider", "pricing_provider_procedure"):
                assert await session.scalar(text(f'SELECT count(*) FROM "{schema}".{name}')) == 0
            with pytest.raises(DBAPIError, match="permission denied"):
                async with session.begin_nested():
                    await session.execute(text(f'SELECT count(*) FROM "{schema}".pricing_procedure'))
        async with actors.builder.begin() as session:
            for name in ("code_catalog", "claims_code_catalog"):
                assert (
                    await session.scalar(
                        text(f"""SELECT count(*) FROM "{schema}".{name} WHERE code='synthetic-code'""")
                    )
                    == 1
                )
            assert await session.scalar(text(f'SELECT count(*) FROM "{schema}".pricing_procedure')) == 0
            assert (
                await session.scalar(
                    text(f'SELECT count(*) FROM "{activation.dictionary_predecessor_schema}".code_catalog')
                )
                == 1
            )
        await _check_archive_rollback(actors, schema, activation, options["catalog_publication"], monkeypatch)


async def _check_archive_rollback(actors, schema, activation, policy, monkeypatch):
    """Reject stale generations and keep the live dictionary readable during the physical restore."""
    async with actors.publisher.begin() as session:
        for table, assignment in (
            ("catalog_writer_generation", "generation=gen_random_uuid()"),
            ("code_sets_result_generation", "local_generation=local_generation+1"),
        ):
            with pytest.raises(RuntimeError, match="generation"):
                async with session.begin_nested():
                    await session.execute(text(f'UPDATE "{schema}".{table} SET {assignment}'))
                    await native.rollback_terminal_archive(session, activation, catalog_publication=policy)
    from tests.catalog_writer_publication_cases import observe_cutover_conflict

    attempted = observe_cutover_conflict(monkeypatch)
    is_drug_archive = activation.importer_id == "drug-claims"
    companion = "drug_claims_code_catalog" if is_drug_archive else "claims_code_catalog"
    pinned = "pricing_prescription" if is_drug_archive else "pricing_provider_procedure"

    async def restore():
        async with actors.publisher.begin() as session:
            return await native.rollback_terminal_archive(session, activation, catalog_publication=policy)

    async with asyncio.TaskGroup() as tasks:
        async with actors.builder.begin() as pin:
            await pin.execute(text(f'SELECT count(*) FROM "{schema}".{pinned}'))
            restore_task = tasks.create_task(restore())
            await asyncio.wait_for(attempted.wait(), 10)
            async with actors.builder.begin() as reader:
                await reader.execute(text("SET LOCAL lock_timeout='150ms'"))
                assert await reader.scalar(text(f'SELECT count(*) FROM "{schema}".{companion}')) == 1
                assert (
                    await reader.scalar(
                        text(f"SELECT count(*) FROM \"{schema}\".code_catalog WHERE code='synthetic-code'")
                    )
                    == 1
                )
    parked = restore_task.result()
    async with actors.builder.begin() as reader:
        assert await reader.scalar(text(f'SELECT count(*) FROM "{parked}".{companion}')) == 1
        assert await reader.scalar(text(f'SELECT count(*) FROM "{schema}".{companion}')) == 0
        assert await reader.scalar(text(f'SELECT count(*) FROM "{schema}".code_catalog')) == 1
    async with actors.publisher.begin() as session:
        if is_drug_archive:
            assert await session.scalar(text(f'SELECT count(*) FROM "{schema}".pricing_prescription')) == 0
            assert await session.scalar(text(f'SELECT count(*) FROM "{parked}".pricing_prescription')) == 1
        else:
            revision = text(f'SELECT input_revision FROM "{schema}_control".procedure_taxonomy_publication')
            assert await session.scalar(revision) == 2
        slot = text(f'SELECT generation FROM "{schema}".catalog_writer_generation WHERE importer=:importer')
        assert await session.scalar(slot, {"importer": activation.importer_id}) is None


async def verify_drug_archive_exchange(monkeypatch):
    """Restore the prescription, scoped dictionary and shared dictionary from a managed drug archive."""
    from tests.catalog_writer_publication_cases import _install_slot

    async with _resources(monkeypatch, separate_writer_owners=True) as (actors, settings):
        await _install_slot(actors, settings.schema)
        schema = "mrf"
        async with actors.engine.begin() as admin:
            await admin.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
            await admin.execute(text(f'ALTER SCHEMA "{settings.schema}" RENAME TO mrf'))
        await _prepare_effects(actors, schema)
        options = archive_dictionary_options(schema, actors.roles["owner"], actors.roles["builder"])
        policy = replace(options["catalog_publication"], companion_owner=actors.roles["companion_owner"])
        options["catalog_publication"] = policy
        async with actors.publisher.begin() as session:
            activation = await _activate_archive(session, schema, options, "drug-claims", "HP_RX_CODE")
        await _check_archive_rollback(actors, schema, activation, policy, monkeypatch)


async def _assert_protected_refusal(session, arguments, authority):
    with pytest.raises(native.ReferenceFamilyArchiveError, match="requires installed"):
        async with session.begin_nested():
            await native.activate_validated_reference_family_stage(session, **arguments, cutover=authority)
    assert await session.scalar(text("SELECT to_regclass('mrf.pricing_prescription') IS NULL"))
    assert await session.scalar(text("SELECT count(*) FROM mrf.code_catalog")) == 1


async def verify_standalone_archive_activation(monkeypatch):
    """Managed activation needs both migrations; ordinary standalone receive remains compatible."""
    from tests.catalog_writer_publication_cases import install_companion_generation
    from tests.test_reference_family_archive_postgres import _restore_dictionary_family

    async with _resources(monkeypatch) as (actors, settings):
        schema = "mrf"
        monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema)
        async with actors.publisher.begin() as session:
            await session.execute(text(f'ALTER SCHEMA "{settings.schema}" RENAME TO mrf'))
        await _prepare_effects(actors, schema)
        options = archive_dictionary_options(schema, actors.roles["owner"], actors.roles["builder"])
        async with actors.engine.begin() as admin:
            await admin.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
        async with actors.publisher.begin() as session:
            ownership, manifest, _ = await _restore_dictionary_family(session, "drug-claims", "HP_RX_CODE")
            profile = native.reference_family_profile_contract(manifest)
            previous = await native.capture_reference_family_incumbent(
                session, importer_id="drug-claims", schema_name=schema
            )
            validation = await native.prepare_reference_family_activation(
                session, ownership=ownership, manifest=manifest, package_id="b" * 64, profile_contract=profile
            )
            arguments_by_field = dict(
                ownership=ownership, manifest=manifest, expected_incumbent=previous, validation_receipt=validation
            )
            authority = native.ReferenceFamilyCutoverAuthority(
                "b" * 64, profile, "manual", stage_read_only=True, **options
            )
            protected_policy = replace(options["catalog_publication"], companion_owner=actors.roles["publisher"])
            protected = replace(authority, catalog_publication=protected_policy)
            await _assert_protected_refusal(session, arguments_by_field, protected)
            await (await session.connection()).run_sync(install_companion_generation)
            for name in ("code_sets_result_generation", "ms_drg_result_generation"):
                await session.execute(text(f'DROP TABLE "{schema}"."{name}"'))
            await _assert_protected_refusal(session, arguments_by_field, protected)
            await session.execute(text(f'DROP TABLE "{schema}".catalog_writer_generation'))
            activation = await native.activate_validated_reference_family_stage(
                session, **arguments_by_field, cutover=authority
            )
        async with actors.publisher.begin() as session:
            assert activation.terminal_rollback is None
            with pytest.raises(native.ReferenceFamilyArchiveError, match="no managed rollback"):
                await native.rollback_terminal_archive(
                    session, activation, catalog_publication=options["catalog_publication"]
                )
            assert await session.scalar(text(f'SELECT count(*) FROM "{schema}".pricing_prescription')) == 1
