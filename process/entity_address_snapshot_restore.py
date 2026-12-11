# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Restore a verified unified-address archive into one local native stage."""

from __future__ import annotations

import importlib
import json
from dataclasses import dataclass
from typing import Any, Mapping
from uuid import UUID

from sqlalchemy import MetaData, text
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateTable

from db.connection import db
from process import entity_address_snapshot_alias as alias_authority
from process import reference_family_archive as family_archive
from process.entity_address_snapshot_ownership import (
    EntityAddressArchiveOwnershipError,
    EntityAddressArchiveStageOwnership,
    capture_created_entity_address_archive_stage,
    cleanup_entity_address_archive_stage,
    entity_address_archive_stage_schema,
    validate_entity_address_archive_stage_ownership,
    verify_entity_address_archive_stage_ownership,
)
from process.entity_address_snapshot_receipt import (
    CONTRACT,
    LEGACY_CONTRACT,
    EntityAddressArchiveReceipt,
    EntityAddressArchiveReceiptError,
    EntityAddressStageIntegrityReceipt,
    capture_entity_address_archive_receipt,
    capture_entity_address_stage_integrity_receipt,
    validate_entity_address_archive_receipt,
    validate_entity_address_stage_integrity_receipt,
)

adoption = importlib.import_module("process.entity_address_snapshot_adoption")
entity_address_unified = importlib.import_module("process.entity_address_unified")


class EntityAddressSnapshotRestoreError(RuntimeError):
    """A restored address archive is not locally owned or ready for cutover."""


@dataclass(frozen=True)
class PreparedEntityAddressSnapshotRestore:
    """One verified local stage plus the native cutover preparation it owns."""

    ownership: EntityAddressArchiveStageOwnership
    db_schema: str
    import_date: str
    stage_relations: tuple[tuple[str, str], ...]
    semantic_receipt: EntityAddressArchiveReceipt
    stage_integrity: EntityAddressStageIntegrityReceipt
    prepared: adoption.PreparedEntityAddressSnapshotAdoption
    context: dict[str, Any]
    native_validation: dict[str, Any]

    def as_dict(self) -> dict[str, Any]:
        """Return serializable local fences for a later activation rehydration."""

        return {
            "ownership": self.ownership.as_dict(),
            "db_schema": self.db_schema,
            "import_date": self.import_date,
            "stage_relations": [
                {"schema_name": schema, "relation_name": name} for schema, name in self.stage_relations
            ],
            "semantic_receipt": self.semantic_receipt.as_dict(),
            "stage_integrity": self.stage_integrity.as_dict(),
            "context": _json_object(self.context, "context"),
            "native_validation": _json_object(self.native_validation, "native_validation"),
        }


def _json_object(value: Any, label: str) -> dict[str, Any]:
    """Copy one bounded JSON object and reject non-serializable coordinator state."""

    if not isinstance(value, Mapping):
        raise EntityAddressSnapshotRestoreError(f"entity-address restore {label} is invalid")
    try:
        copied = json.loads(json.dumps(dict(value), sort_keys=True, separators=(",", ":")))
    except (TypeError, ValueError) as error:
        raise EntityAddressSnapshotRestoreError(f"entity-address restore {label} is invalid") from error
    if not isinstance(copied, dict):
        raise EntityAddressSnapshotRestoreError(f"entity-address restore {label} is invalid")
    return copied


def _require_caller_transaction(session: Any) -> None:
    if not callable(getattr(session, "in_transaction", None)) or not session.in_transaction():
        raise EntityAddressSnapshotRestoreError("entity-address restore requires a caller transaction")


def _models() -> tuple[type, ...]:
    models = (
        entity_address_unified.EntityAddressUnified,
        *entity_address_unified.SUPPORT_TABLE_MODELS,
    )
    table_names = tuple(model.__tablename__ for model in models)
    if len(models) != 7 or len(set(table_names)) != 7:
        raise EntityAddressSnapshotRestoreError("entity-address restore model family is invalid")
    return models


def _quoted(value: str) -> str:
    return f'"{value}"'


def _stage_plan(
    *,
    db_schema: str,
    import_date: str,
) -> tuple[str, str, dict[str, str]]:
    """Reuse the native stage-name validator and retain the closed table mapping."""

    try:
        (
            stage_cls,
            support_stage_class_map,
            _swaps,
            _patch_statements,
            _relation_names,
            _required_names,
        ) = adoption._prepared_full_result_stage(
            db_schema=db_schema,
            import_date=import_date,
        )
    except ValueError as error:
        raise EntityAddressSnapshotRestoreError("entity-address restore destination is invalid") from error
    stage_table_by_name = {
        entity_address_unified.EntityAddressUnified.__tablename__: stage_cls.__tablename__,
        **{model.__tablename__: stage_model.__tablename__ for model, stage_model in support_stage_class_map.items()},
    }
    if (
        set(stage_table_by_name) != {model.__tablename__ for model in _models()}
        or len(set(stage_table_by_name.values())) != 7
    ):
        raise EntityAddressSnapshotRestoreError("entity-address restore stage mapping is invalid")
    return db_schema.strip(), import_date.strip(), stage_table_by_name


def _additional_index_sql(
    *,
    schema_name: str,
    table_name: str,
    stage_table_name: str,
    index: Mapping[str, Any],
) -> str:
    """Build one trusted model-defined index with its final native stage name."""

    elements = index.get("index_elements")
    index_name = index.get("name")
    if (
        not isinstance(elements, (tuple, list))
        or not elements
        or not all(isinstance(index_element, str) for index_element in elements)
    ):
        raise EntityAddressSnapshotRestoreError("entity-address restore model index is invalid")
    if not isinstance(index_name, str) or not index_name:
        index_name = "_".join(elements)
    expected_name = entity_address_unified._stage_index_name(stage_table_name, index_name)
    using = index.get("using")
    include = index.get("include") or ()
    where = index.get("where")
    if using is not None and not isinstance(using, str):
        raise EntityAddressSnapshotRestoreError("entity-address restore model index is invalid")
    if not isinstance(include, (tuple, list)) or not all(isinstance(index_element, str) for index_element in include):
        raise EntityAddressSnapshotRestoreError("entity-address restore model index is invalid")
    if where is not None and not isinstance(where, str):
        raise EntityAddressSnapshotRestoreError("entity-address restore model index is invalid")
    using_sql = f" USING {using}" if using else ""
    include_sql = f" INCLUDE ({', '.join(include)})" if include else ""
    where_sql = f" WHERE {where}" if where else ""
    return (
        f"CREATE INDEX {_quoted(expected_name)} ON {_quoted(schema_name)}.{_quoted(table_name)}"
        f"{using_sql} ({', '.join(elements)}){include_sql}{where_sql}"
    )


async def _create_model_relations(
    session: Any,
    *,
    schema_name: str,
    stage_names: Mapping[str, str],
    import_date: str,
    contract=LEGACY_CONTRACT,
) -> None:
    """Precreate ordinary stage columns and enabled indexes before data-only restore."""

    metadata = MetaData(schema=schema_name)
    for model in _models():
        stage_model = model if contract == CONTRACT else entity_address_unified.make_class(model, import_date)
        table = stage_model.__table__.to_metadata(metadata, schema=schema_name, name=model.__tablename__)
        if contract == CONTRACT:
            for constraint in table.constraints:
                constraint.ddl_if(callable_=lambda *_args, **_kwargs: False)
        if model is entity_address_unified.EntityAddressUnified:
            from sqlalchemy import Column

            table.append_column(Column("payer_positive_logits", postgresql.JSONB))
        statement = str(CreateTable(table).compile(dialect=postgresql.dialect()))
        await session.execute(text(statement))
        for index in () if contract == CONTRACT else getattr(model, "__my_additional_indexes__", ()) or ():
            if not entity_address_unified._is_stage_index_enabled(stage_model, index):
                continue
            await session.execute(
                text(
                    _additional_index_sql(
                        schema_name=schema_name,
                        table_name=model.__tablename__,
                        stage_table_name=stage_names[model.__tablename__],
                        index=index,
                    )
                )
            )

    if contract == CONTRACT:
        table = alias_authority.EntityAddressAliasAuthority.__table__.to_metadata(metadata, schema=schema_name)
        for constraint in table.constraints:
            constraint.ddl_if(callable_=lambda *_args, **_kwargs: False)
        await session.execute(text(str(CreateTable(table).compile(dialect=postgresql.dialect()))))


async def complete_entity_address_archive_restore(session, *, owner, db_schema, import_date):
    """Finish model keys and indexes on the owning publisher session after COPY."""
    _require_caller_transaction(session)
    owner = await verify_entity_address_archive_stage_ownership(session, owner=owner)
    expected = (*[model.__tablename__ for model in _models()], alias_authority.AUTHORITY_TABLE)
    if owner.relation_names != tuple(sorted(expected)):
        raise EntityAddressSnapshotRestoreError("entity-address v2 inventory differs")
    _schema, date, names = _stage_plan(db_schema=db_schema, import_date=import_date)
    metadata = MetaData(schema=owner.schema_name)
    for model in _models():
        table = model.__table__.to_metadata(metadata, schema=owner.schema_name, name=model.__tablename__)
        await family_archive._create_table_constraints(session, table)
        for index in getattr(model, "__my_additional_indexes__", ()) or ():
            await session.execute(
                text(
                    _additional_index_sql(
                        schema_name=owner.schema_name,
                        table_name=model.__tablename__,
                        stage_table_name=names[model.__tablename__],
                        index=index,
                    )
                )
            )
        await family_archive._create_table_constraints(session, table, backing_indexes=False)
    table = alias_authority.EntityAddressAliasAuthority.__table__.to_metadata(metadata, schema=owner.schema_name)
    await family_archive._create_table_constraints(session, table)
    await family_archive._validate_model_foreign_keys(session, metadata)


async def precreate_entity_address_archive_restore(
    session: Any,
    *,
    dataset_id: UUID,
    db_schema: str,
    import_date: str,
    contract=LEGACY_CONTRACT,
) -> EntityAddressArchiveStageOwnership:
    """Create one empty, UUID-owned seven-table target for a data-only restore."""

    _require_caller_transaction(session)
    if contract not in (CONTRACT, LEGACY_CONTRACT):
        raise EntityAddressSnapshotRestoreError("entity-address restore contract is unsupported")
    schema_name = entity_address_archive_stage_schema(dataset_id)
    _destination_schema, normalized_date, stage_names = _stage_plan(
        db_schema=db_schema,
        import_date=import_date,
    )
    try:
        await session.execute(text(f"CREATE SCHEMA {_quoted(schema_name)}"))
        await _create_model_relations(
            session, schema_name=schema_name, stage_names=stage_names, import_date=normalized_date, contract=contract
        )
        return await capture_created_entity_address_archive_stage(session, dataset_id=dataset_id)
    except EntityAddressArchiveOwnershipError as error:
        raise EntityAddressSnapshotRestoreError(str(error)) from error


async def _actual_receipt(
    session: Any,
    *,
    schema_name: str,
    expected: EntityAddressArchiveReceipt,
) -> None:
    """Compare the restored local rows and schema to the portable archive receipt."""

    main = entity_address_unified.EntityAddressUnified.__tablename__
    expected_shape = next(table.schema_sha256 for table in expected.tables if table.table_name == main)
    await _restore_legacy_score_layout(session, schema_name, expected_shape)
    actual = await capture_entity_address_archive_receipt(session, schema_name=schema_name, contract=expected.contract)
    if actual.as_dict() != expected.as_dict():
        raise EntityAddressSnapshotRestoreError("entity-address restore semantic receipt differs")


async def _restore_legacy_score_layout(session, schema, expected_shape):
    # Data-only archives omit columns missing in the source. Restore the exact
    # historic shape only on the private receiver, before it can be published.
    from process import entity_address_snapshot_receipt as receipt

    main = entity_address_unified.EntityAddressUnified.__tablename__
    await receipt._normalize_receipt_session(session, schema)
    oid = await receipt._relation_oid(session, schema, main)
    if not await session.scalar(
        text(
            "SELECT EXISTS(SELECT FROM pg_attribute WHERE attrelid=:oid AND attname='payer_positive_logits' "
            "AND attnum>0 AND NOT attisdropped)"
        ),
        {"oid": oid},
    ):
        return

    if await receipt._schema_identity(session, oid, schema, main, omit_payer_logits=True) != expected_shape:
        return
    table = f"{_quoted(schema)}.{_quoted(main)}"
    populated = await session.scalar(
        text(f"SELECT EXISTS(SELECT FROM {table} WHERE payer_positive_logits IS NOT NULL)")
    )
    if populated:
        raise EntityAddressSnapshotRestoreError("legacy address archive contains payer weights")
    await session.execute(text(f"ALTER TABLE {table} DROP COLUMN payer_positive_logits"))


async def _local_relation_handle(session, schema_name, relation_name):
    """Resolve a current native index/sequence handle; never retain it as identity."""
    handle = await session.scalar(
        text("SELECT to_regclass(:relation)::oid"), {"relation": f"{_quoted(schema_name)}.{_quoted(relation_name)}"}
    )
    if type(handle) is not int or handle <= 0:
        raise EntityAddressSnapshotRestoreError("entity-address restore named relation is unavailable")
    return handle


async def _primary_index_name(session: Any, relation_oid: int) -> str:
    value = await session.scalar(
        text(
            "SELECT index_relation.relname FROM pg_catalog.pg_index AS index_meta "
            "JOIN pg_catalog.pg_class AS index_relation ON index_relation.oid = index_meta.indexrelid "
            "WHERE index_meta.indrelid = :relation_oid AND index_meta.indisprimary IS TRUE"
        ),
        {"relation_oid": relation_oid},
    )
    if not isinstance(value, str) or not value:
        raise EntityAddressSnapshotRestoreError("entity-address restore primary index is unavailable")
    return value


async def _owned_sequence_names(session: Any, relation_oid: int) -> tuple[str, ...]:
    """Return only serial or identity sequences owned by one captured stage relation."""

    rows = (
        await session.execute(
            text(
                "SELECT sequence_relation.relname FROM pg_catalog.pg_class AS sequence_relation "
                "JOIN pg_catalog.pg_depend AS dependency ON dependency.classid = 'pg_class'::regclass "
                "AND dependency.objid = sequence_relation.oid "
                "WHERE sequence_relation.relkind = 'S' AND dependency.refclassid = 'pg_class'::regclass "
                "AND dependency.refobjid = :relation_oid AND dependency.deptype IN ('a', 'i') "
                "ORDER BY sequence_relation.relname"
            ),
            {"relation_oid": relation_oid},
        )
    ).mappings()
    sequence_names = tuple(str(row["relname"]) for row in rows)
    if len(sequence_names) != len(set(sequence_names)):
        raise EntityAddressSnapshotRestoreError("entity-address restore sequence ownership is invalid")
    return sequence_names


def _stage_sequence_name(table_name: str, stage_table_name: str, sequence_name: str) -> str:
    """Derive a native stage sequence name without accepting arbitrary destination DDL."""

    prefix = table_name + "_"
    if not sequence_name.startswith(prefix):
        raise EntityAddressSnapshotRestoreError("entity-address restore sequence name is invalid")
    expected_name = stage_table_name + sequence_name.removeprefix(table_name)
    if len(expected_name.encode("utf-8")) > entity_address_unified.POSTGRES_IDENTIFIER_MAX_LENGTH:
        raise EntityAddressSnapshotRestoreError("entity-address restore sequence name is invalid")
    return expected_name


async def _lock_owned_restore_relations(
    session: Any, owner: EntityAddressArchiveStageOwnership, *, read_only: bool = False
) -> None:
    """Pin the token-named owner tables before rechecking and changing their defaults."""

    table_names = ", ".join(
        f"{_quoted(owner.schema_name)}.{_quoted(table_name)}" for table_name in owner.relation_names
    )
    mode = "ACCESS SHARE MODE NOWAIT" if read_only else "ACCESS EXCLUSIVE MODE"
    await session.execute(text(f"LOCK TABLE {table_names} IN {mode}"))


async def _reset_restored_evidence_sequence(session: Any, owner: EntityAddressArchiveStageOwnership) -> None:
    """Advance the verified local evidence sequence past data-only restored identifiers."""

    evidence_table_name = entity_address_unified.EntityAddressEvidence.__tablename__
    evidence_relation_oid = await _local_relation_handle(session, owner.schema_name, evidence_table_name)
    expected_sequence_name = f"{evidence_table_name}_evidence_id_seq"
    if not isinstance(evidence_relation_oid, int) or await _owned_sequence_names(session, evidence_relation_oid) != (
        expected_sequence_name,
    ):
        raise EntityAddressSnapshotRestoreError("entity-address restore evidence sequence is invalid")
    sequence_reference = f"{owner.schema_name}.{expected_sequence_name}"
    table_reference = f"{_quoted(owner.schema_name)}.{_quoted(evidence_table_name)}"
    sequence_value = await session.scalar(
        text(
            f"SELECT pg_catalog.setval(to_regclass(:sequence_reference), "
            f"GREATEST(COALESCE((SELECT MAX(evidence_id) FROM {table_reference}), 1), 1), "
            f"EXISTS (SELECT 1 FROM {table_reference}))"
        ),
        {"sequence_reference": sequence_reference},
    )
    if not isinstance(sequence_value, int) or sequence_value < 1:
        raise EntityAddressSnapshotRestoreError("entity-address restore evidence sequence is unavailable")


async def _move_owned_relations(
    session: Any,
    *,
    owner: EntityAddressArchiveStageOwnership,
    db_schema: str,
    stage_names: Mapping[str, str],
    heaps=False,
) -> tuple[tuple[str, str], ...]:
    """Move the validated named family; local handles are used only for structural DDL."""
    moved_names = []
    for table_name in owner.relation_names:
        if table_name == alias_authority.AUTHORITY_TABLE:
            continue
        stage_name = stage_names[table_name]
        local_handle = await _local_relation_handle(session, owner.schema_name, table_name)
        primary = None if heaps else await _primary_index_name(session, local_handle)
        sequences = await _owned_sequence_names(session, local_handle)
        await session.execute(
            text(f"ALTER TABLE {_quoted(owner.schema_name)}.{_quoted(table_name)} RENAME TO {_quoted(stage_name)}")
        )
        primary_name = entity_address_unified._stage_index_name(stage_name, "primary")
        if primary is not None and primary != primary_name:
            await session.execute(
                text(f"ALTER INDEX {_quoted(owner.schema_name)}.{_quoted(primary)} RENAME TO {_quoted(primary_name)}")
            )
        for sequence in sequences:
            name = _stage_sequence_name(table_name, stage_name, sequence)
            await session.execute(
                text(f"ALTER SEQUENCE {_quoted(owner.schema_name)}.{_quoted(sequence)} RENAME TO {_quoted(name)}")
            )
        await session.execute(
            text(f"ALTER TABLE {_quoted(owner.schema_name)}.{_quoted(stage_name)} SET SCHEMA {_quoted(db_schema)}")
        )
        moved_names.append((db_schema, stage_name))
    return tuple(sorted(moved_names))


async def _verify_moved_stage_relations(
    session: Any, *, db_schema: str, stage_relations: tuple[tuple[str, str], ...]
) -> None:
    """Require each moved name to remain a native persistent table."""
    await _verify_stored_stage_relations(session, db_schema=db_schema, stage_relations=stage_relations)


async def _require_empty_owned_schema(session: Any, owner: EntityAddressArchiveStageOwnership) -> None:
    """Allow only the declared retained alias table and its native indexes."""
    exists = await session.scalar(
        text("SELECT to_regnamespace(:schema_name) IS NOT NULL"), {"schema_name": owner.schema_name}
    )
    if exists is not True:
        raise EntityAddressSnapshotRestoreError("entity-address restore namespace is unavailable")
    alias = alias_authority.AUTHORITY_TABLE if alias_authority.AUTHORITY_TABLE in owner.relation_names else ""
    remaining = await session.scalar(
        text(
            "SELECT count(*) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
            "WHERE n.nspname=:schema_name AND c.relname<>:alias AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_index i "
            "JOIN pg_catalog.pg_class t ON t.oid=i.indrelid WHERE i.indexrelid=c.oid AND t.relnamespace=n.oid AND t.relname=:alias)"
        ),
        {"schema_name": owner.schema_name, "alias": alias},
    )
    if int(remaining or 0):
        raise EntityAddressSnapshotRestoreError("entity-address restore ownership namespace is not empty")
    if alias:
        await session.execute(text(f"SELECT 1 FROM {_quoted(owner.schema_name)}.{_quoted(alias)} LIMIT 0"))


async def _drop_empty_owned_schema(session: Any, owner: EntityAddressArchiveStageOwnership) -> None:
    await _require_empty_owned_schema(session, owner)
    await session.execute(text(f"DROP SCHEMA {_quoted(owner.schema_name)}"))


async def _return_owned_relations(session, *, owner, db_schema, stage_names) -> None:
    """Return prepared heaps to their declared private names in the same transaction."""
    await _require_empty_owned_schema(session, owner)
    stages = tuple(sorted((db_schema, stage_names[name]) for name in owner.relation_names if name in stage_names))
    await _verify_moved_stage_relations(session, db_schema=db_schema, stage_relations=stages)
    evidence = entity_address_unified.EntityAddressEvidence.__tablename__
    for table_name in owner.relation_names:
        if table_name == alias_authority.AUTHORITY_TABLE:
            continue
        stage = stage_names[table_name]
        local_handle = await _local_relation_handle(session, db_schema, stage)
        sequences = await _owned_sequence_names(session, local_handle)
        if sequences != ((stage + "_evidence_id_seq",) if table_name == evidence else ()):
            raise EntityAddressSnapshotRestoreError("entity-address restore sequence ownership changed")
        await session.execute(
            text(f"ALTER TABLE {_quoted(db_schema)}.{_quoted(stage)} SET SCHEMA {_quoted(owner.schema_name)}")
        )
        await session.execute(
            text(f"ALTER TABLE {_quoted(owner.schema_name)}.{_quoted(stage)} RENAME TO {_quoted(table_name)}")
        )
        for sequence in sequences:
            await session.execute(
                text(
                    f"ALTER SEQUENCE {_quoted(owner.schema_name)}.{_quoted(sequence)} RENAME TO {_quoted(table_name + '_evidence_id_seq')}"
                )
            )
    await verify_entity_address_archive_stage_ownership(session, owner=owner)


async def finalize_entity_address_archive_restore(
    session: Any,
    *,
    owner: Mapping[str, Any] | EntityAddressArchiveStageOwnership,
    semantic_receipt: Mapping[str, Any] | EntityAddressArchiveReceipt,
    db_schema: str,
    import_date: str,
) -> PreparedEntityAddressSnapshotRestore:
    """Validate, move, and natively prepare one restored local archive in one transaction."""

    _require_caller_transaction(session)
    if validate_entity_address_archive_receipt(semantic_receipt).contract == CONTRACT:
        raise EntityAddressSnapshotRestoreError("entity-address v2 requires protected loaded preparation")
    try:
        validated_owner = validate_entity_address_archive_stage_ownership(owner)
        validated_receipt = validate_entity_address_archive_receipt(semantic_receipt)
        await _lock_owned_restore_relations(session, validated_owner)
        validated_owner = await verify_entity_address_archive_stage_ownership(session, owner=validated_owner)
    except (EntityAddressArchiveOwnershipError, EntityAddressArchiveReceiptError) as error:
        raise EntityAddressSnapshotRestoreError(str(error)) from error
    normalized_schema, normalized_date, stage_names = _stage_plan(
        db_schema=db_schema,
        import_date=import_date,
    )
    if normalized_schema == validated_owner.schema_name:
        raise EntityAddressSnapshotRestoreError("entity-address restore destination must differ from owned schema")
    await _actual_receipt(session, schema_name=validated_owner.schema_name, expected=validated_receipt)
    await _reset_restored_evidence_sequence(session, validated_owner)
    stage_relations = await _move_owned_relations(
        session,
        owner=validated_owner,
        db_schema=normalized_schema,
        stage_names=stage_names,
    )
    await _verify_moved_stage_relations(session, db_schema=normalized_schema, stage_relations=stage_relations)
    await _drop_empty_owned_schema(session, validated_owner)
    async with db.bind_existing_session(session):
        prepared = await adoption.prepare_completed_entity_address_snapshot_adoption(
            db_schema=normalized_schema,
            import_date=normalized_date,
        )
    stage_integrity = await capture_entity_address_stage_integrity_receipt(
        session,
        schema_name=normalized_schema,
        stage_table_names=stage_names,
    )
    return PreparedEntityAddressSnapshotRestore(
        ownership=validated_owner,
        db_schema=normalized_schema,
        import_date=normalized_date,
        stage_relations=stage_relations,
        semantic_receipt=validated_receipt,
        stage_integrity=stage_integrity,
        prepared=prepared,
        context=_json_object(prepared.context, "context"),
        native_validation=_json_object(prepared.publish_validation, "native_validation"),
    )


def _stored_stage_oids(value: Any, stage_names: Mapping[str, str]) -> tuple[tuple[str, int], ...]:
    if not isinstance(value, list):
        raise EntityAddressSnapshotRestoreError("entity-address restore stage ownership is invalid")
    stage_oid_pairs = []
    for entry in value:
        if (
            not isinstance(entry, Mapping)
            or set(entry) != {"table_name", "oid"}
            or not isinstance(entry["table_name"], str)
        ):
            raise EntityAddressSnapshotRestoreError("entity-address restore stage ownership is invalid")
        stage_oid_pairs.append((entry["table_name"], entry["oid"]))
    expected_names = tuple(sorted(stage_names.values()))
    if tuple(name for name, _ in sorted(stage_oid_pairs)) != expected_names:
        raise EntityAddressSnapshotRestoreError("entity-address restore stage ownership is invalid")
    return tuple(sorted(stage_oid_pairs))


async def _verify_stored_stage_relations(
    session: Any, *, db_schema: str, stage_relations: tuple[tuple[str, str], ...]
) -> None:
    """Resolve native tables by qualified name without comparing retained catalog tokens."""
    for schema, name in stage_relations:
        if schema != db_schema:
            raise EntityAddressSnapshotRestoreError("entity-address restore stage namespace differs")
        exists = await session.scalar(
            text(
                "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
                "WHERE n.nspname=:schema_name AND c.relname=:table_name AND c.relkind IN ('r','p') AND c.relpersistence='p')"
            ),
            {"schema_name": schema, "table_name": name},
        )
        if exists is not True:
            raise EntityAddressSnapshotRestoreError("entity-address restore named stage is unavailable")


async def _lock_stored_stage_relations(
    session: Any, *, db_schema: str, stage_relations: tuple[tuple[str, str], ...]
) -> None:
    """Pin named restored rows through validation and the atomic activation."""
    if any(schema != db_schema for schema, _name in stage_relations):
        raise EntityAddressSnapshotRestoreError("entity-address restore stage namespace differs")
    relations = ", ".join(f"{_quoted(schema)}.{_quoted(name)}" for schema, name in stage_relations)
    await session.execute(text(f"LOCK TABLE {relations} IN SHARE MODE"))


_RESTORE_CONTEXT_FIELDS = {
    "address_alias_generation",
    "stage_persistence",
    "phase_timings",
    "dependency_bindings",
    "snapshot_contract",
    "protected_owner_oid",
    "publisher_selected_inputs",
    "stage_relations",
    "protected_stage_oids",
    "geo_assurance_candidate_relation",
    "geo_assurance_projected_rows",
    "geo_assurance_changed_rows",
    "geo_assurance_version",
    "geo_assurance_relation_signature",
    "geo_assurance_active_version",
    "geo_assurance_active_relation",
    "geo_assurance_forced_full_projection",
    "invalid_geo_assurance_rows",
}


def _rehydrated_context(stored_context: Any, *, db_schema: str) -> dict[str, Any]:
    """Require the exact durable native preparation context before cutover."""

    context = _json_object(stored_context, "context")
    allowed_generation_fields = {
        "result_generation_mode",
        "source_serving_generation",
    }
    if (
        not {"address_alias_generation", "stage_persistence"} <= set(context)
        or set(context) - _RESTORE_CONTEXT_FIELDS - allowed_generation_fields
        or type(context["address_alias_generation"]) is not int
        or context["address_alias_generation"] < 0
        or context["stage_persistence"] != "p"
        or ("snapshot_contract" in context and context["snapshot_contract"] != CONTRACT)
    ):
        raise EntityAddressSnapshotRestoreError("entity-address restore context is invalid")
    if (
        "geo_assurance_forced_full_projection" in context
        and type(context["geo_assurance_forced_full_projection"]) is not bool
    ):
        raise EntityAddressSnapshotRestoreError("entity-address restore context is invalid")
    for field in ("geo_assurance_projected_rows", "geo_assurance_changed_rows", "invalid_geo_assurance_rows"):
        if field in context and (type(context[field]) is not int or context[field] < 0):
            raise EntityAddressSnapshotRestoreError("entity-address restore context is invalid")
    generation_fields = set(context) & allowed_generation_fields
    if generation_fields and generation_fields != allowed_generation_fields:
        raise EntityAddressSnapshotRestoreError("entity-address restore context is invalid")
    if not generation_fields:
        context["result_generation_mode"] = "adoption"
        context["source_serving_generation"] = None
    elif context["result_generation_mode"] != "adoption":
        raise EntityAddressSnapshotRestoreError("entity-address restore context is invalid")
    elif context["source_serving_generation"] is not None:
        try:
            context["source_serving_generation"] = (
                adoption.result_generation.validate_entity_address_serving_generation(
                    context["source_serving_generation"]
                ).as_dict()
            )
        except ValueError as error:
            raise EntityAddressSnapshotRestoreError("entity-address restore context is invalid") from error
    _rehydrate_dependency_context(context, db_schema)
    return context


def _rehydrate_dependency_context(context, db_schema):
    """Bind the selected logical input names while retaining legacy wire metadata."""
    from process.entity_address_dependency_bindings import (
        PUBLISHER_SELECTED_INPUTS_CONTRACT,
        publisher_selected_input_names,
        validate_publisher_selected_inputs,
    )

    if "dependency_bindings" in context:
        try:
            projection = entity_address_unified.geo_projection
            validator = (
                projection.validate_projection_dependency_qnames
                if projection._is_named_binding_family(context["dependency_bindings"])
                else projection.validate_projection_dependency_bindings
            )
            context["dependency_bindings"] = validator(db_schema, context["dependency_bindings"])
        except ValueError as error:
            raise EntityAddressSnapshotRestoreError("entity-address restore dependency bindings are invalid") from error
    if "publisher_selected_inputs" in context:
        try:
            selected = validate_publisher_selected_inputs(db_schema, context["publisher_selected_inputs"])
            observed_names = publisher_selected_input_names(
                db_schema,
                {
                    "contract": PUBLISHER_SELECTED_INPUTS_CONTRACT,
                    "dependency_bindings": context.get("dependency_bindings"),
                },
            )
            if context.get("snapshot_contract") != CONTRACT or observed_names != publisher_selected_input_names(
                db_schema, selected
            ):
                raise ValueError("selected inputs differ")
            context["publisher_selected_inputs"] = selected
        except ValueError as error:
            raise EntityAddressSnapshotRestoreError("entity-address restore selected inputs are invalid") from error


def _rehydrated_native_validation(value: Any, context: Mapping[str, Any]) -> dict[str, Any]:
    """Bind the durable native validation to the same alias generation as preparation."""

    native_validation = _json_object(value, "native_validation")
    if native_validation.get("address_alias_generation") != context["address_alias_generation"]:
        raise EntityAddressSnapshotRestoreError("entity-address restore native validation is invalid")
    return native_validation


_RESTORE_STATE_FIELDS = {
    "ownership",
    "db_schema",
    "import_date",
    "semantic_receipt",
    "stage_integrity",
    "context",
    "native_validation",
}


def _validated_rehydration_state(
    stored: Mapping[str, Any],
) -> tuple[
    str,
    str,
    dict[str, str],
    tuple[tuple[str, str], ...],
    EntityAddressStageIntegrityReceipt,
    dict[str, Any],
    dict[str, Any],
]:
    """Validate durable restore fields and return only the pinned local activation state."""

    if not isinstance(stored, Mapping) or set(stored) not in (
        _RESTORE_STATE_FIELDS | {"stage_relations"},
        _RESTORE_STATE_FIELDS | {"stage_relation_oids"},
    ):
        raise EntityAddressSnapshotRestoreError("entity-address restore record is invalid")
    owner, semantic_receipt = _validated_restore_input(stored)
    schema_name, import_date, stage_names = _stage_plan(
        db_schema=stored["db_schema"], import_date=stored["import_date"]
    )
    expected_names = tuple(sorted((schema_name, name) for name in stage_names.values()))
    if "stage_relations" in stored:
        entries = stored["stage_relations"]
        if not isinstance(entries, list) or any(
            not isinstance(entry, Mapping) or set(entry) != {"schema_name", "relation_name"} for entry in entries
        ):
            raise EntityAddressSnapshotRestoreError("entity-address restore stage ownership is invalid")
        stage_relations = tuple((entry["schema_name"], entry["relation_name"]) for entry in entries)
    else:
        stage_relations = tuple(
            (schema_name, name) for name, _token in _stored_stage_oids(stored["stage_relation_oids"], stage_names)
        )
    if stage_relations != expected_names:
        raise EntityAddressSnapshotRestoreError("entity-address restore stage ownership is invalid")
    if not isinstance(stored["semantic_receipt"], Mapping) or semantic_receipt.as_dict() != dict(
        stored["semantic_receipt"]
    ):
        raise EntityAddressSnapshotRestoreError("entity-address restore semantic receipt is invalid")
    try:
        stage_integrity = validate_entity_address_stage_integrity_receipt(
            stored["stage_integrity"],
            stage_table_names=stage_names,
        )
    except EntityAddressArchiveReceiptError as error:
        raise EntityAddressSnapshotRestoreError(str(error)) from error
    context = _rehydrated_context(stored["context"], db_schema=schema_name)
    if (context.get("snapshot_contract") == CONTRACT) != (semantic_receipt.contract == CONTRACT):
        raise EntityAddressSnapshotRestoreError("entity-address restore context contract differs")
    native_validation = _rehydrated_native_validation(stored["native_validation"], context)
    return schema_name, import_date, stage_names, stage_relations, stage_integrity, context, native_validation


def _validated_restore_input(stored):
    """Require the recorded contract to own exactly its supported seven or eight relations."""
    try:
        owner = validate_entity_address_archive_stage_ownership(stored["ownership"])
        semantic_receipt = validate_entity_address_archive_receipt(stored["semantic_receipt"])
        if len(owner.relation_names) != (8 if semantic_receipt.contract == CONTRACT else 7):
            raise EntityAddressArchiveOwnershipError("entity-address restore contract inventory differs")
    except (EntityAddressArchiveOwnershipError, EntityAddressArchiveReceiptError) as error:
        raise EntityAddressSnapshotRestoreError(str(error)) from error
    return owner, semantic_receipt


async def rehydrate_entity_address_archive_restore(
    session: Any,
    *,
    stored: Mapping[str, Any],
) -> adoption.PreparedEntityAddressSnapshotAdoption:
    """Recheck the prepared stage before rebuilding its native cutover plan.

    Callers must complete this potentially full-table receipt scan before asking
    the native publisher to acquire serving-relation cutover locks. The retained
    stage SHARE locks then keep the verified rows and schema stable through the
    caller-owned activation transaction.
    """

    _require_caller_transaction(session)
    semantic = stored.get("semantic_receipt") if isinstance(stored, Mapping) else None
    if isinstance(semantic, Mapping) and semantic.get("contract") == CONTRACT:
        raise EntityAddressSnapshotRestoreError("entity-address v2 requires authenticated sealed activation")
    (
        normalized_schema,
        normalized_date,
        stage_names,
        stage_relations,
        stage_integrity,
        context,
        native_validation,
    ) = _validated_rehydration_state(stored)
    await _lock_stored_stage_relations(session, db_schema=normalized_schema, stage_relations=stage_relations)
    await _verify_stored_stage_relations(session, db_schema=normalized_schema, stage_relations=stage_relations)
    actual_stage_integrity = await capture_entity_address_stage_integrity_receipt(
        session,
        schema_name=normalized_schema,
        stage_table_names=stage_names,
    )
    if actual_stage_integrity.as_dict() != stage_integrity.as_dict():
        raise EntityAddressSnapshotRestoreError("entity-address restore stage integrity differs")
    (
        stage_cls,
        support_stage_class_map,
        swaps,
        patch_statements,
        relation_names,
        required_names,
    ) = adoption._prepared_full_result_stage(db_schema=normalized_schema, import_date=normalized_date)
    return adoption.PreparedEntityAddressSnapshotAdoption(
        db_schema=normalized_schema,
        stage_cls=stage_cls,
        support_stage_class_map=support_stage_class_map,
        swaps=swaps,
        patch_statements=patch_statements,
        relation_names=relation_names,
        required_names=required_names,
        context=context,
        publish_validation=native_validation,
    )


__all__ = [
    "EntityAddressSnapshotRestoreError",
    "PreparedEntityAddressSnapshotRestore",
    "cleanup_entity_address_archive_stage",
    "complete_entity_address_archive_restore",
    "finalize_entity_address_archive_restore",
    "precreate_entity_address_archive_restore",
    "rehydrate_entity_address_archive_restore",
]
