# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Prepare and atomically activate one restored unified-address destination."""

from __future__ import annotations

import importlib
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from typing import Any, Mapping

from sqlalchemy import text

from db.connection import db
from process.entity_address_cutover_contract import preserve_transaction_sql_settings
from process.entity_address_result_generation import (
    EntityAddressServingGeneration,
    validate_entity_address_serving_generation,
)
from process.entity_address_snapshot_alias import (
    EntityAddressAliasSemanticReceipt,
    EntityAddressSnapshotAliasError,
    _capture_alias_semantic_receipt,
    capture_entity_address_alias_semantic_receipt,
    require_matching_entity_address_alias_semantics,
    validate_entity_address_alias_semantic_receipt,
)
from process.entity_address_snapshot_ownership import (
    EntityAddressArchiveOwnershipError,
    EntityAddressArchiveStageOwnership,
    validate_entity_address_archive_stage_ownership,
    verify_entity_address_archive_stage_ownership,
)
from process.entity_address_snapshot_receipt import (
    CONTRACT as ARCHIVE_CONTRACT,
)
from process.entity_address_snapshot_receipt import (
    STAGE_INTEGRITY_CONTRACT,
    EntityAddressArchiveReceipt,
    EntityAddressArchiveReceiptError,
    EntityAddressArchiveTableReceipt,
    EntityAddressStageIntegrityReceipt,
    capture_entity_address_archive_receipt,
    capture_entity_address_stage_integrity_receipt,
    validate_entity_address_archive_receipt,
    validate_entity_address_stage_integrity_receipt,
)
from process.registry.factory import lazy_module_proxy

geo_projection = lazy_module_proxy("api.ptg2_geo_projection")
adoption = importlib.import_module("process.entity_address_snapshot_adoption")
restore = importlib.import_module("process.entity_address_snapshot_restore")
entity_address_unified = lazy_module_proxy("process.entity_address_unified")

CONTRACT = "entity_address_snapshot_destination.postgres.v1"
SET_CONTRACT = "entity_address_snapshot_destination.postgres.v2"
BASE_VERSION_REMAP_CONTRACT = "entity_address_base_version_remap.postgres.v1"
SET_BASE_VERSION_REMAP_CONTRACT = "entity_address_base_version_remap.postgres.v2"
GEO_PREPARATION_CONTRACT = "entity_address_geo_assurance_preparation.postgres.v1"
GEO_NAMED_PREPARATION_CONTRACT = "entity_address_geo_assurance_preparation.postgres.v2"
_LOCAL_GEO_DEPENDENCIES = (
    "npi_address",
    "mrf_address",
    "doctor_clinician_address",
    "geo_zip_lookup",
)
_SHARED_GEO_DEPENDENCIES = ("tiger.zip_state", "tiger.zcta5")
_RECEIPT_SETTING_NAMES = (
    "TimeZone",
    "DateStyle",
    "IntervalStyle",
    "extra_float_digits",
    "bytea_output",
    "work_mem",
    "search_path",
)


class EntityAddressSnapshotDestinationError(RuntimeError):
    """A restored address result cannot be prepared or activated locally."""


@dataclass(frozen=True)
class EntityAddressBaseVersionRemapEvidence:
    """Bounded proof of the only supported source-to-destination remap."""

    source_alias_generation: int
    destination_alias_generation: int
    alias_rows_bound: int
    alias_rows_rewritten: int
    null_rows_preserved: int
    plain_base_rows_preserved: int
    pre_remap_content_sha256: str = ""
    post_remap_content_sha256: str = ""
    contract: str = BASE_VERSION_REMAP_CONTRACT

    def as_dict(self) -> dict[str, Any]:
        """Return the durable local remap receipt."""

        fields_dict = {**self.__dict__}
        if self.contract == SET_BASE_VERSION_REMAP_CONTRACT:
            del fields_dict["pre_remap_content_sha256"], fields_dict["post_remap_content_sha256"]
        return fields_dict


@dataclass(frozen=True)
class EntityAddressGeoAssurancePreparation:
    """Destination-local identity of one fully projected stage candidate."""

    stage_table_oid: object = field(compare=False)
    projected_rows: int
    relation_signature: geo_projection.ProjectionRelationSignature
    publisher_selected_inputs_sha256: str | None = field(default=None, compare=False)
    stage_relation: tuple[str, str] | None = None

    def as_dict(self) -> dict[str, Any]:
        """Return the bounded local geo-assurance receipt."""

        receipt_by_field = {
            "contract": GEO_PREPARATION_CONTRACT,
            "geo_assurance_version": geo_projection.GEO_ASSURANCE_VERSION,
            "stage_table_oid": self.stage_table_oid,
            "projected_rows": self.projected_rows,
            "relation_signature": {
                name: [first_component, second_component]
                for name, first_component, second_component in self.relation_signature
            },
        }
        if self.stage_relation is not None:
            receipt_by_field["contract"] = GEO_NAMED_PREPARATION_CONTRACT
            del receipt_by_field["stage_table_oid"]
            receipt_by_field["stage_relation"] = {
                "schema_name": self.stage_relation[0],
                "relation_name": self.stage_relation[1],
            }
        if self.publisher_selected_inputs_sha256 is not None:
            receipt_by_field["publisher_selected_inputs_sha256"] = self.publisher_selected_inputs_sha256
        return receipt_by_field


@dataclass(frozen=True)
class PreparedEntityAddressSnapshotDestination:
    """Serializable local preparation required for conditional activation."""

    restored: restore.PreparedEntityAddressSnapshotRestore
    source_semantic_receipt: EntityAddressArchiveReceipt
    source_alias_receipt: EntityAddressAliasSemanticReceipt
    destination_alias_receipt: EntityAddressAliasSemanticReceipt
    base_version_remap: EntityAddressBaseVersionRemapEvidence
    geo_assurance: EntityAddressGeoAssurancePreparation

    def as_dict(self) -> dict[str, Any]:
        """Return the complete destination-local activation contract."""

        return {
            "contract": SET_CONTRACT if self.source_semantic_receipt.contract == ARCHIVE_CONTRACT else CONTRACT,
            "restored": self.restored.as_dict(),
            "source_semantic_receipt": self.source_semantic_receipt.as_dict(),
            "source_alias_receipt": self.source_alias_receipt.as_dict(),
            "destination_alias_receipt": self.destination_alias_receipt.as_dict(),
            "base_version_remap": self.base_version_remap.as_dict(),
            "geo_assurance": self.geo_assurance.as_dict(),
        }


def _require_caller_transaction(session: Any) -> None:
    if not callable(getattr(session, "in_transaction", None)) or not session.in_transaction():
        raise EntityAddressSnapshotDestinationError("entity-address destination requires a caller transaction")


@asynccontextmanager
async def _preserve_receipt_settings() -> AsyncIterator[None]:
    """Strictly restore receipt GUCs, including the list-valued search path."""

    previous_settings = []
    for setting_name in _RECEIPT_SETTING_NAMES:
        setting_value = await db.scalar(
            "SELECT pg_catalog.current_setting(:setting_name)",
            setting_name=setting_name,
        )
        previous_settings.append((setting_name, str(setting_value)))
    async with db.transaction():
        yield
        for setting_name, setting_value in previous_settings:
            await db.scalar(
                "SELECT pg_catalog.set_config(:setting_name, :setting_value, true)",
                setting_name=setting_name,
                setting_value=setting_value,
            )


async def _destination_alias_binding(
    session: Any,
    *,
    db_schema: str,
    source_alias_receipt: Mapping[str, Any] | EntityAddressAliasSemanticReceipt,
    provisional: bool = False,
) -> tuple[EntityAddressAliasSemanticReceipt, EntityAddressAliasSemanticReceipt]:
    """Lock aliases first and require portable equality without counter equality."""

    try:
        source_alias = validate_entity_address_alias_semantic_receipt(source_alias_receipt)
        async with preserve_transaction_sql_settings(
            db,
            ("work_mem",),
            entity_address_unified._sql_literal,
        ):
            if provisional:
                destination_alias = await _capture_alias_semantic_receipt(
                    session, schema_name=db_schema, provisional=True
                )
            else:
                destination_alias = await capture_entity_address_alias_semantic_receipt(session, schema_name=db_schema)
        require_matching_entity_address_alias_semantics(source_alias, destination_alias)
    except (EntityAddressSnapshotAliasError, ValueError) as error:
        raise EntityAddressSnapshotDestinationError(str(error)) from error
    return source_alias, destination_alias


async def _base_version_counts(
    session: Any,
    *,
    schema_name: str,
    source_alias_version: str,
    table_name: str | None = None,
) -> tuple[int, int, int, int]:
    """Classify every source base version into one closed supported set."""

    version_table = table_name or entity_address_unified.EntityAddressUnified.__tablename__
    counts = (
        (
            await session.execute(
                text(
                    f"SELECT COUNT(*) FILTER (WHERE base_address_version IS NULL) AS null_rows, "
                    "COUNT(*) FILTER (WHERE base_address_version = :plain_base) AS plain_rows, "
                    "COUNT(*) FILTER (WHERE base_address_version = :source_alias) AS alias_rows, "
                    "COUNT(*) FILTER (WHERE base_address_version IS NOT NULL "
                    "AND base_address_version <> :plain_base "
                    "AND base_address_version <> :source_alias) AS unsupported_rows "
                    f'FROM "{schema_name}"."{version_table}"'
                ),
                {
                    "plain_base": entity_address_unified.BASE_ADDRESS_VERSION,
                    "source_alias": source_alias_version,
                },
            )
        )
        .mappings()
        .one()
    )
    return tuple(
        int(counts[field_name]) for field_name in ("null_rows", "plain_rows", "alias_rows", "unsupported_rows")
    )


async def _remap_base_versions(
    session: Any,
    *,
    schema_name: str,
    source_alias: EntityAddressAliasSemanticReceipt,
    destination_alias: EntityAddressAliasSemanticReceipt,
    pre_remap_receipt: EntityAddressArchiveReceipt,
) -> tuple[EntityAddressBaseVersionRemapEvidence, EntityAddressArchiveReceipt]:
    """Validate the closed version set and remap only source-bound alias rows."""

    prefix = entity_address_unified.ALIAS_BASE_ADDRESS_VERSION_PREFIX
    source_version = f"{prefix}{source_alias.local_generation}"
    destination_version = f"{prefix}{destination_alias.local_generation}"
    null_rows, plain_rows, alias_rows, unsupported_rows = await _base_version_counts(
        session,
        schema_name=schema_name,
        source_alias_version=source_version,
    )
    if unsupported_rows:
        raise EntityAddressSnapshotDestinationError(
            "entity-address source base_address_version is unsupported or inconsistent"
        )
    rewritten_rows = 0
    if source_version != destination_version:
        table_name = entity_address_unified.EntityAddressUnified.__tablename__
        update_result = await session.execute(
            text(
                f'UPDATE "{schema_name}"."{table_name}" '
                "SET base_address_version = :destination_alias "
                "WHERE base_address_version = :source_alias"
            ),
            {"source_alias": source_version, "destination_alias": destination_version},
        )
        rewritten_rows = int(update_result.rowcount or 0)
    if rewritten_rows not in {0, alias_rows} or (
        source_version != destination_version and rewritten_rows != alias_rows
    ):
        raise EntityAddressSnapshotDestinationError("entity-address base_address_version remap row count differs")
    if pre_remap_receipt.contract == ARCHIVE_CONTRACT:
        return EntityAddressBaseVersionRemapEvidence(
            source_alias.local_generation,
            destination_alias.local_generation,
            alias_rows,
            rewritten_rows,
            null_rows,
            plain_rows,
            contract=SET_BASE_VERSION_REMAP_CONTRACT,
        ), pre_remap_receipt
    return await _capture_legacy_remap(
        session,
        schema_name,
        source_alias,
        destination_alias,
        pre_remap_receipt,
        (alias_rows, rewritten_rows, null_rows, plain_rows),
    )


async def _capture_legacy_remap(
    session,
    schema_name,
    source_alias,
    destination_alias,
    pre_remap_receipt,
    counts,
):
    """Preserve the recorded v1 full-content receipt after its historical remap."""
    alias_rows, rewritten_rows, null_rows, plain_rows = counts
    async with _preserve_receipt_settings():
        post_remap_receipt = await capture_entity_address_archive_receipt(
            session,
            schema_name=schema_name,
        )
    evidence = EntityAddressBaseVersionRemapEvidence(
        source_alias_generation=source_alias.local_generation,
        destination_alias_generation=destination_alias.local_generation,
        alias_rows_bound=alias_rows,
        alias_rows_rewritten=rewritten_rows,
        null_rows_preserved=null_rows,
        plain_base_rows_preserved=plain_rows,
        pre_remap_content_sha256=pre_remap_receipt.content_sha256,
        post_remap_content_sha256=post_remap_receipt.content_sha256,
    )
    return evidence, post_remap_receipt


def _geo_signature(
    value: object,
    *,
    db_schema: str,
) -> geo_projection.ProjectionRelationSignature:
    """Decode declared QNames and retain opaque legacy metadata without assigning freshness."""
    try:
        return geo_projection.projection_relation_signature_tuple(db_schema, value)
    except ValueError as error:
        raise EntityAddressSnapshotDestinationError(
            "entity-address geo-assurance dependency signature is invalid"
        ) from error


def _geo_binding_names(db_schema, bindings):
    """Validate declared names while leaving saved compatibility tokens uninterpreted."""
    if bindings is None:
        return None
    validator = (
        geo_projection.validate_projection_dependency_qnames
        if geo_projection._is_named_binding_family(bindings)
        else geo_projection.validate_projection_dependency_bindings
    )
    validated = validator(db_schema, bindings)
    return {
        name: {field: binding[field] for field in ("schema_name", "table_name")} for name, binding in validated.items()
    }


async def _capture_geo_preparation(
    session: Any,
    *,
    db_schema: str,
    stage_table_oid=None,
    projected_rows: int,
    dependency_bindings=None,
    publisher_selected_inputs_sha256=None,
    stage_relation_name=None,
) -> EntityAddressGeoAssurancePreparation:
    """Bind current logical input declarations and accounting to the validated named stage."""
    signature_sql = geo_projection.projection_relation_signature_sql(
        db_schema, **({} if dependency_bindings is None else {"dependency_bindings": dependency_bindings})
    )
    match_sql = (
        "TRUE"
        if dependency_bindings is None
        else geo_projection.projection_dependency_bindings_match_sql(db_schema, dependency_bindings)
    )
    state = (
        (
            await session.execute(
                text(
                    "SELECT candidate_geo_assurance_version,candidate_relation_signature,candidate_projected_rows,candidate_dependency_bindings, "
                    f"{signature_sql} AS current_signature, {match_sql} AS bindings_match "
                    f'FROM "{db_schema}"."{geo_projection.GEO_ASSURANCE_STATE_TABLE}" WHERE singleton IS TRUE'
                )
            )
        )
        .mappings()
        .one_or_none()
    )
    if (
        state is None
        or state["candidate_geo_assurance_version"] != geo_projection.GEO_ASSURANCE_VERSION
        or state["candidate_projected_rows"] != projected_rows
        or state["bindings_match"] is not True
    ):
        raise EntityAddressSnapshotDestinationError("entity-address geo-assurance candidate is stale")
    signature = geo_projection.projection_named_relation_signature(
        db_schema, state["candidate_relation_signature"], dependency_bindings
    )
    current = geo_projection.projection_named_relation_signature(
        db_schema, state["current_signature"], dependency_bindings
    )
    supplied_bindings = _geo_binding_names(db_schema, dependency_bindings)
    saved_bindings = _geo_binding_names(db_schema, state.get("candidate_dependency_bindings"))
    if signature != current or saved_bindings != supplied_bindings:
        raise EntityAddressSnapshotDestinationError("entity-address geo-assurance candidate is stale")
    if type(stage_relation_name) is not str:
        raise EntityAddressSnapshotDestinationError("entity-address geo-assurance stage name is required")
    stage_name = geo_projection._sql_identifier(stage_relation_name, field_name="address stage")
    return EntityAddressGeoAssurancePreparation(
        stage_table_oid=None,
        projected_rows=projected_rows,
        relation_signature=signature,
        publisher_selected_inputs_sha256=publisher_selected_inputs_sha256,
        stage_relation=(db_schema, stage_name),
    )


async def _prepare_moved_destination(
    session: Any,
    *,
    db_schema: str,
    import_date: str,
    stage_names: Mapping[str, str],
    source_serving_generation: EntityAddressServingGeneration | None,
    dependency_bindings=None,
) -> tuple[
    adoption.PreparedEntityAddressSnapshotAdoption,
    EntityAddressGeoAssurancePreparation,
    EntityAddressStageIntegrityReceipt,
]:
    """Project real local geo assurance and run native stage validation."""

    main_stage = stage_names[entity_address_unified.EntityAddressUnified.__tablename__]
    stage_rows = int(await session.scalar(text(f'SELECT COUNT(*) FROM "{db_schema}"."{main_stage}"')) or 0)
    geo_context_map: dict[str, Any] = {}
    projected_rows = await entity_address_unified._materialize_geo_assurance(
        db_schema,
        main_stage,
        force=True,
        context=geo_context_map,
        run_id="",
        stage_rows=stage_rows,
        **({} if dependency_bindings is None else {"dependency_bindings": dependency_bindings}),
    )
    prepared = await adoption.prepare_completed_entity_address_snapshot_adoption(
        db_schema=db_schema,
        import_date=import_date,
        preserve_unversioned_base_rows=True,
        source_serving_generation=source_serving_generation,
    )
    prepared.context.update(geo_context_map)
    if dependency_bindings is not None:
        prepared.context["dependency_bindings"] = dependency_bindings
    geo_preparation = await _capture_geo_preparation(
        session,
        db_schema=db_schema,
        stage_relation_name=prepared.stage_cls.__tablename__,
        projected_rows=projected_rows,
        **({} if dependency_bindings is None else {"dependency_bindings": dependency_bindings}),
    )
    async with _preserve_receipt_settings():
        stage_integrity = await capture_entity_address_stage_integrity_receipt(
            session,
            schema_name=db_schema,
            stage_table_names=stage_names,
        )
    return prepared, geo_preparation, stage_integrity


async def _validate_owned_source(
    session: Any,
    *,
    owner: Mapping[str, Any] | EntityAddressArchiveStageOwnership,
    semantic_receipt: Mapping[str, Any] | EntityAddressArchiveReceipt,
    db_schema: str,
    import_date: str,
) -> tuple[
    EntityAddressArchiveStageOwnership,
    EntityAddressArchiveReceipt,
    str,
    str,
    dict[str, str],
]:
    """Validate and pin the exact restored source family."""

    try:
        validated_owner = validate_entity_address_archive_stage_ownership(owner)
        source_receipt = validate_entity_address_archive_receipt(semantic_receipt)
        await restore._lock_owned_restore_relations(session, validated_owner)
        validated_owner = await verify_entity_address_archive_stage_ownership(
            session,
            owner=validated_owner,
        )
        normalized_schema, normalized_date, stage_names = restore._stage_plan(
            db_schema=db_schema,
            import_date=import_date,
        )
        async with _preserve_receipt_settings():
            await restore._actual_receipt(
                session,
                schema_name=validated_owner.schema_name,
                expected=source_receipt,
            )
    except (
        EntityAddressArchiveOwnershipError,
        EntityAddressArchiveReceiptError,
        restore.EntityAddressSnapshotRestoreError,
        ValueError,
    ) as error:
        raise EntityAddressSnapshotDestinationError(str(error)) from error
    return validated_owner, source_receipt, normalized_schema, normalized_date, stage_names


async def _move_remapped_destination(
    session: Any,
    *,
    validated_owner: EntityAddressArchiveStageOwnership,
    normalized_schema: str,
    stage_names: Mapping[str, str],
    preserve_private_stage: bool = False,
) -> tuple[tuple[str, str], ...]:
    """Move the validated remapped family into its native stage names."""

    await restore._reset_restored_evidence_sequence(session, validated_owner)
    stage_relations = await restore._move_owned_relations(
        session,
        owner=validated_owner,
        db_schema=normalized_schema,
        stage_names=stage_names,
    )
    await restore._verify_moved_stage_relations(
        session,
        db_schema=normalized_schema,
        stage_relations=stage_relations,
    )
    if not preserve_private_stage:
        await restore._drop_empty_owned_schema(session, validated_owner)
    return stage_relations


async def prepare_entity_address_archive_destination(
    session: Any,
    *,
    owner: Mapping[str, Any] | EntityAddressArchiveStageOwnership,
    semantic_receipt: Mapping[str, Any] | EntityAddressArchiveReceipt,
    source_alias_receipt: Mapping[str, Any] | EntityAddressAliasSemanticReceipt,
    db_schema: str,
    import_date: str,
    source_serving_generation: Mapping[str, Any] | EntityAddressServingGeneration | None = None,
    dependency_bindings: Mapping[str, Mapping[str, Any]] | None = None,
) -> PreparedEntityAddressSnapshotDestination:
    """Validate, remap, project, and prepare a restored local result.

    ``source_serving_generation`` is the source capture's portable origin
    tuple. ``None`` explicitly selects generation-less manual compatibility.
    ``dependency_bindings`` declares trusted local input names, never peer
    metadata. Native locks and access preserve the selected inputs through
    validation and publication; logical signatures remain portable.
    """
    _require_caller_transaction(session)
    if dependency_bindings is not None:
        validator = (
            geo_projection.validate_projection_dependency_qnames
            if geo_projection._is_named_binding_family(dependency_bindings)
            else geo_projection.validate_projection_dependency_bindings
        )
        dependency_bindings = validator(db_schema, dependency_bindings)
    async with db.bind_existing_session(session):
        return await _prepare_bound_destination(
            session,
            {
                "owner": owner,
                "semantic_receipt": semantic_receipt,
                "source_alias_receipt": source_alias_receipt,
                "db_schema": db_schema,
                "import_date": import_date,
                "source_serving_generation": source_serving_generation,
                "dependency_bindings": dependency_bindings,
            },
        )


def _validated_source_generation(
    source_generation: Mapping[str, Any] | EntityAddressServingGeneration | None,
) -> EntityAddressServingGeneration | None:
    """Normalize the source identity into the destination error contract."""

    try:
        if source_generation is None:
            return None
        return validate_entity_address_serving_generation(source_generation)
    except ValueError as error:
        raise EntityAddressSnapshotDestinationError("entity-address source serving generation is invalid") from error


async def _prepare_bound_destination(session, destination_payload, *, preserve_private_stage=False):
    """Prepare while the module database uses the caller-owned session."""
    validated_source_generation = _validated_source_generation(destination_payload.get("source_serving_generation"))
    source_alias, destination_alias = await _destination_alias_binding(
        session,
        db_schema=destination_payload["db_schema"],
        source_alias_receipt=destination_payload["source_alias_receipt"],
        provisional=preserve_private_stage,
    )
    validated_owner, source_receipt, normalized_schema, normalized_date, stage_names = await _validate_owned_source(
        session,
        owner=destination_payload["owner"],
        semantic_receipt=destination_payload["semantic_receipt"],
        db_schema=destination_payload["db_schema"],
        import_date=destination_payload["import_date"],
    )
    remap_evidence, post_remap_receipt = await _remap_base_versions(
        session,
        schema_name=validated_owner.schema_name,
        source_alias=source_alias,
        destination_alias=destination_alias,
        pre_remap_receipt=source_receipt,
    )
    stage_relations = await _move_remapped_destination(
        session,
        validated_owner=validated_owner,
        normalized_schema=normalized_schema,
        stage_names=stage_names,
        preserve_private_stage=preserve_private_stage,
    )
    prepared, geo_preparation, stage_integrity = await _prepare_moved_destination(
        session,
        db_schema=normalized_schema,
        import_date=normalized_date,
        stage_names=stage_names,
        source_serving_generation=validated_source_generation,
        dependency_bindings=destination_payload.get("dependency_bindings"),
    )
    prepared_destination = PreparedEntityAddressSnapshotDestination(
        restored=_prepared_restore_receipt(
            validated_owner=validated_owner,
            normalized_date=normalized_date,
            stage_relations=stage_relations,
            post_remap_receipt=post_remap_receipt,
            stage_integrity=stage_integrity,
            prepared=prepared,
        ),
        source_semantic_receipt=source_receipt,
        source_alias_receipt=source_alias,
        destination_alias_receipt=destination_alias,
        base_version_remap=remap_evidence,
        geo_assurance=geo_preparation,
    )
    if preserve_private_stage:
        await restore._return_owned_relations(
            session, owner=validated_owner, db_schema=normalized_schema, stage_names=stage_names
        )
    return prepared_destination


def _prepared_restore_receipt(
    *,
    validated_owner: EntityAddressArchiveStageOwnership,
    normalized_date: str,
    stage_relations: tuple[tuple[str, str], ...],
    post_remap_receipt: EntityAddressArchiveReceipt,
    stage_integrity: EntityAddressStageIntegrityReceipt,
    prepared: adoption.PreparedEntityAddressSnapshotAdoption,
) -> restore.PreparedEntityAddressSnapshotRestore:
    """Build the existing native restore contract from destination evidence."""

    return restore.PreparedEntityAddressSnapshotRestore(
        ownership=validated_owner,
        db_schema=prepared.db_schema,
        import_date=normalized_date,
        stage_relations=stage_relations,
        semantic_receipt=post_remap_receipt,
        stage_integrity=stage_integrity,
        prepared=prepared,
        context=restore._json_object(prepared.context, "context"),
        native_validation=restore._json_object(
            prepared.publish_validation,
            "native_validation",
        ),
    )


def _main_table_receipt(
    receipt: EntityAddressArchiveReceipt,
) -> EntityAddressArchiveTableReceipt:
    """Return the main-table member from one validated archive receipt."""

    table_name = entity_address_unified.EntityAddressUnified.__tablename__
    return next(table for table in receipt.tables if table.table_name == table_name)


def _validated_remap_evidence(
    remap_value: object,
    *,
    source_receipt: EntityAddressArchiveReceipt,
    restored_receipt: EntityAddressArchiveReceipt,
    source_alias: EntityAddressAliasSemanticReceipt,
    destination_alias: EntityAddressAliasSemanticReceipt,
) -> EntityAddressBaseVersionRemapEvidence:
    """Bind persisted remap counts and digests to both retained receipts."""

    fields = {
        "contract",
        "source_alias_generation",
        "destination_alias_generation",
        "alias_rows_bound",
        "alias_rows_rewritten",
        "null_rows_preserved",
        "plain_base_rows_preserved",
        "pre_remap_content_sha256",
        "post_remap_content_sha256",
    }
    is_set = source_receipt.contract == ARCHIVE_CONTRACT
    if is_set:
        fields -= {"pre_remap_content_sha256", "post_remap_content_sha256"}
    if not isinstance(remap_value, Mapping) or set(remap_value) != fields:
        raise EntityAddressSnapshotDestinationError("entity-address base_address_version remap receipt is invalid")
    count_fields = (
        "alias_rows_bound",
        "alias_rows_rewritten",
        "null_rows_preserved",
        "plain_base_rows_preserved",
    )
    source_generation = remap_value["source_alias_generation"]
    destination_generation = remap_value["destination_alias_generation"]
    counts_valid = all(type(remap_value[field]) is int and remap_value[field] >= 0 for field in count_fields)
    expected_rewritten = remap_value["alias_rows_bound"] if source_generation != destination_generation else 0
    if (
        remap_value["contract"] != (SET_BASE_VERSION_REMAP_CONTRACT if is_set else BASE_VERSION_REMAP_CONTRACT)
        or source_generation != source_alias.local_generation
        or destination_generation != destination_alias.local_generation
        or not counts_valid
        or remap_value["alias_rows_rewritten"] != expected_rewritten
        or (not is_set and remap_value["pre_remap_content_sha256"] != source_receipt.content_sha256)
        or (not is_set and remap_value["post_remap_content_sha256"] != restored_receipt.content_sha256)
        or source_receipt.schema_sha256 != restored_receipt.schema_sha256
        or sum(remap_value[field] for field in count_fields if field != "alias_rows_rewritten")
        != _main_table_receipt(source_receipt).row_count
    ):
        raise EntityAddressSnapshotDestinationError("entity-address base_address_version remap receipt is invalid")
    return EntityAddressBaseVersionRemapEvidence(
        source_alias_generation=source_generation,
        destination_alias_generation=destination_generation,
        alias_rows_bound=remap_value["alias_rows_bound"],
        alias_rows_rewritten=remap_value["alias_rows_rewritten"],
        null_rows_preserved=remap_value["null_rows_preserved"],
        plain_base_rows_preserved=remap_value["plain_base_rows_preserved"],
        pre_remap_content_sha256=remap_value.get("pre_remap_content_sha256", ""),
        post_remap_content_sha256=remap_value.get("post_remap_content_sha256", ""),
        contract=remap_value["contract"],
    )


def _validated_geo_preparation(geo_value: object, *, db_schema: str) -> EntityAddressGeoAssurancePreparation:
    """Preserve raw legacy metadata or validate the complete named stage receipt."""
    fields = {"contract", "geo_assurance_version", "projected_rows", "relation_signature"}
    named = isinstance(geo_value, Mapping) and geo_value.get("contract") == GEO_NAMED_PREPARATION_CONTRACT
    fields.add("stage_relation" if named else "stage_table_oid")
    if (
        not isinstance(geo_value, Mapping)
        or set(geo_value) not in (fields, fields | {"publisher_selected_inputs_sha256"})
        or geo_value["contract"] not in (GEO_PREPARATION_CONTRACT, GEO_NAMED_PREPARATION_CONTRACT)
        or type(geo_value["geo_assurance_version"]) is not int
        or geo_value["geo_assurance_version"] != geo_projection.GEO_ASSURANCE_VERSION
        or type(geo_value["projected_rows"]) is not int
        or geo_value["projected_rows"] < 0
    ):
        raise EntityAddressSnapshotDestinationError("entity-address geo-assurance preparation receipt is invalid")
    selected_digest = geo_value.get("publisher_selected_inputs_sha256")
    if "publisher_selected_inputs_sha256" in geo_value and (
        not isinstance(selected_digest, str)
        or len(selected_digest) != 64
        or any(character not in "0123456789abcdef" for character in selected_digest)
    ):
        raise EntityAddressSnapshotDestinationError("entity-address selected input digest is invalid")
    stage_relation = None
    if named:
        relation = geo_value["stage_relation"]
        if (
            not isinstance(relation, Mapping)
            or set(relation) != {"schema_name", "relation_name"}
            or relation["schema_name"] != db_schema
            or type(relation["relation_name"]) is not str
        ):
            raise EntityAddressSnapshotDestinationError("entity-address geo-assurance stage name is invalid")
        try:
            stage_relation = (
                db_schema,
                geo_projection._sql_identifier(relation["relation_name"], field_name="address stage"),
            )
        except ValueError as error:
            raise EntityAddressSnapshotDestinationError(
                "entity-address geo-assurance preparation receipt is invalid"
            ) from error
    try:
        signature = geo_projection.projection_relation_signature_tuple(
            db_schema, geo_value["relation_signature"], allow_opaque_legacy=not named
        )
    except ValueError as error:
        raise EntityAddressSnapshotDestinationError(
            "entity-address geo-assurance preparation receipt is invalid"
        ) from error
    relation_entries = tuple(entry for entry in signature if entry[0] != f"{db_schema}.npi_result_generation")
    if named and not all(type(first) is str and type(second) is str for _, first, second in relation_entries):
        raise EntityAddressSnapshotDestinationError("entity-address geo-assurance named signature is invalid")
    return EntityAddressGeoAssurancePreparation(
        stage_table_oid=None if named else geo_value["stage_table_oid"],
        projected_rows=geo_value["projected_rows"],
        relation_signature=signature,
        publisher_selected_inputs_sha256=selected_digest,
        stage_relation=stage_relation,
    )


def _require_receipt_lineage(
    source_receipt: EntityAddressArchiveReceipt,
    restored_receipt: EntityAddressArchiveReceipt,
    stage_integrity: EntityAddressStageIntegrityReceipt,
) -> None:
    """Bind unchanged support content and main shape across all three receipts."""

    source_by_model = {table.model_name: table for table in source_receipt.tables}
    restored_by_model = {table.model_name: table for table in restored_receipt.tables}
    stage_by_model = {table.model_name: table for table in stage_integrity.tables}
    main_model = entity_address_unified.EntityAddressUnified.__name__
    if source_receipt.contract == ARCHIVE_CONTRACT:
        if restored_receipt.contract != ARCHIVE_CONTRACT or stage_integrity.contract != STAGE_INTEGRITY_CONTRACT:
            raise EntityAddressSnapshotDestinationError("entity-address destination receipt contracts differ")
        for model_name, stage_table in stage_by_model.items():
            source_table, restored_table = source_by_model[model_name], restored_by_model[model_name]
            if (source_table.row_count, source_table.schema_sha256) != (
                restored_table.row_count,
                restored_table.schema_sha256,
            ) or (
                source_table.row_count,
                source_table.schema_sha256,
            ) != (stage_table.row_count, stage_table.schema_sha256):
                raise EntityAddressSnapshotDestinationError("entity-address destination set accounting differs")
        return
    if not (
        source_receipt.main_input_sha256 == restored_receipt.main_input_sha256 == stage_integrity.main_input_sha256
    ):
        raise EntityAddressSnapshotDestinationError("entity-address destination main input lineage differs")
    for model_name, source_table in source_by_model.items():
        restored_table = restored_by_model[model_name]
        stage_table = stage_by_model[model_name]
        source_shape = (source_table.schema_sha256, source_table.row_count)
        restored_shape = (restored_table.schema_sha256, restored_table.row_count)
        stage_shape = (stage_table.schema_sha256, stage_table.row_count)
        if source_shape != restored_shape or restored_shape != stage_shape:
            raise EntityAddressSnapshotDestinationError(
                f"entity-address destination receipt lineage differs for {model_name}"
            )
        if model_name != main_model and not (
            source_table.row_sha256 == restored_table.row_sha256 == stage_table.row_sha256
        ):
            raise EntityAddressSnapshotDestinationError("entity-address destination support receipt lineage differs")


def _validated_destination_metadata(
    stored: Mapping[str, Any],
) -> tuple[
    EntityAddressAliasSemanticReceipt,
    EntityAddressAliasSemanticReceipt,
    EntityAddressBaseVersionRemapEvidence,
]:
    """Validate portable and local destination metadata before database work."""

    fields = {
        "contract",
        "restored",
        "source_semantic_receipt",
        "source_alias_receipt",
        "destination_alias_receipt",
        "base_version_remap",
        "geo_assurance",
    }
    if (
        not isinstance(stored, Mapping)
        or set(stored) != fields
        or stored.get("contract") not in (CONTRACT, SET_CONTRACT)
    ):
        raise EntityAddressSnapshotDestinationError("entity-address destination preparation is invalid")
    try:
        source_receipt = validate_entity_address_archive_receipt(stored["source_semantic_receipt"])
        restored_receipt = validate_entity_address_archive_receipt(stored["restored"]["semantic_receipt"])
        source_alias = validate_entity_address_alias_semantic_receipt(stored["source_alias_receipt"])
        destination_alias = validate_entity_address_alias_semantic_receipt(stored["destination_alias_receipt"])
        _require_destination_contracts(stored["contract"], source_receipt, source_alias, destination_alias)
        _normalized_schema, _normalized_date, stage_names = restore._stage_plan(
            db_schema=stored["restored"]["db_schema"],
            import_date=stored["restored"]["import_date"],
        )
        stage_integrity = validate_entity_address_stage_integrity_receipt(
            stored["restored"]["stage_integrity"],
            stage_table_names=stage_names,
        )
        _require_receipt_lineage(source_receipt, restored_receipt, stage_integrity)
    except (
        EntityAddressArchiveReceiptError,
        EntityAddressSnapshotAliasError,
        EntityAddressSnapshotDestinationError,
        restore.EntityAddressSnapshotRestoreError,
        KeyError,
        TypeError,
        ValueError,
    ) as error:
        raise EntityAddressSnapshotDestinationError("entity-address destination preparation is invalid") from error
    remap = _validated_remap_evidence(
        stored["base_version_remap"],
        source_receipt=source_receipt,
        restored_receipt=restored_receipt,
        source_alias=source_alias,
        destination_alias=destination_alias,
    )
    return source_alias, destination_alias, remap


def _require_destination_contracts(contract, source_receipt, source_alias, destination_alias):
    """Keep legacy row receipts and v2 typed-set authority strictly separate."""
    from process.entity_address_snapshot_alias import SET_CONTRACT as alias_set_contract

    if contract == SET_CONTRACT:
        if (
            source_receipt.contract != ARCHIVE_CONTRACT
            or source_alias.contract != alias_set_contract
            or destination_alias.contract != alias_set_contract
        ):
            raise ValueError("entity-address destination contracts differ")
    else:
        if source_receipt.contract == ARCHIVE_CONTRACT:
            raise ValueError("entity-address destination contracts differ")
        require_matching_entity_address_alias_semantics(source_alias, destination_alias)


async def _require_prepared_base_versions(
    session: Any,
    *,
    prepared: adoption.PreparedEntityAddressSnapshotAdoption,
    remap_evidence: EntityAddressBaseVersionRemapEvidence,
    destination_alias: EntityAddressAliasSemanticReceipt,
) -> None:
    """Recount the closed post-remap version set on the pinned stage."""

    destination_version = (
        f"{entity_address_unified.ALIAS_BASE_ADDRESS_VERSION_PREFIX}{destination_alias.local_generation}"
    )
    null_rows, plain_rows, alias_rows, unsupported_rows = await _base_version_counts(
        session,
        schema_name=prepared.db_schema,
        source_alias_version=destination_version,
        table_name=prepared.stage_cls.__tablename__,
    )
    if (
        unsupported_rows
        or null_rows != remap_evidence.null_rows_preserved
        or plain_rows != remap_evidence.plain_base_rows_preserved
        or alias_rows != remap_evidence.alias_rows_bound
    ):
        raise EntityAddressSnapshotDestinationError("entity-address prepared base_address_version evidence differs")


async def activate_entity_address_archive_destination(
    session: Any,
    *,
    stored: Mapping[str, Any],
    callbacks: adoption.EntityAddressSnapshotAdoptionCallbacks,
) -> dict[str, int | dict[str, int]]:
    """Revalidate and conditionally cut over inside the caller-owned transaction."""

    _require_caller_transaction(session)
    async with db.bind_existing_session(session):
        return await _activate_bound_destination(
            session,
            stored=stored,
            callbacks=callbacks,
        )


async def _activate_bound_destination(
    session: Any,
    *,
    stored: Mapping[str, Any],
    callbacks: adoption.EntityAddressSnapshotAdoptionCallbacks,
) -> dict[str, int | dict[str, int]]:
    """Activate while the module database uses the caller-owned session."""

    prepared = await _validated_bound_destination(session, stored=stored)
    return await adoption.adopt_prepared_entity_address_snapshot(prepared, callbacks=callbacks)


def _logical_geo_preparation(expected_geo, *, prepared, dependency_bindings):
    """Compare the stage's declared name and semantic inputs without interpreting old metadata tokens."""
    expected_stage = (prepared.db_schema, prepared.stage_cls.__tablename__)
    if expected_geo.stage_relation is not None and expected_geo.stage_relation != expected_stage:
        raise EntityAddressSnapshotDestinationError("entity-address geo-assurance stage name differs")
    return replace(
        expected_geo,
        stage_table_oid=None,
        stage_relation=expected_stage,
        relation_signature=geo_projection.projection_named_relation_signature(
            prepared.db_schema,
            {name: [first, second] for name, first, second in expected_geo.relation_signature},
            dependency_bindings,
        ),
    )


async def _validated_bound_destination(session, *, stored):
    """Perform every content-dependent destination check without publishing."""

    source_alias, destination_alias, remap_evidence = _validated_destination_metadata(stored)
    current_alias_source, current_alias = await _destination_alias_binding(
        session,
        db_schema=stored["restored"]["db_schema"],
        source_alias_receipt=source_alias,
    )
    if current_alias_source != source_alias or current_alias.as_dict() != destination_alias.as_dict():
        raise EntityAddressSnapshotDestinationError("entity-address destination alias generation changed")
    async with _preserve_receipt_settings():
        prepared = await restore.rehydrate_entity_address_archive_restore(
            session,
            stored=stored["restored"],
        )
    await _require_prepared_base_versions(
        session,
        prepared=prepared,
        remap_evidence=remap_evidence,
        destination_alias=destination_alias,
    )
    dependency_bindings = prepared.context.get("dependency_bindings")
    await session.execute(
        text(geo_projection.projection_dependency_lock_sql(prepared.db_schema, dependency_bindings=dependency_bindings))
    )
    expected_geo = _validated_geo_preparation(
        stored["geo_assurance"],
        db_schema=prepared.db_schema,
    )
    expected_geo = _logical_geo_preparation(expected_geo, prepared=prepared, dependency_bindings=dependency_bindings)
    actual_geo = await _capture_geo_preparation(
        session,
        db_schema=prepared.db_schema,
        stage_relation_name=prepared.stage_cls.__tablename__,
        projected_rows=expected_geo.projected_rows,
        dependency_bindings=dependency_bindings,
    )
    if actual_geo != expected_geo:
        raise EntityAddressSnapshotDestinationError("entity-address geo-assurance preparation changed")
    return prepared


__all__ = [
    "BASE_VERSION_REMAP_CONTRACT",
    "CONTRACT",
    "GEO_PREPARATION_CONTRACT",
    "EntityAddressBaseVersionRemapEvidence",
    "EntityAddressGeoAssurancePreparation",
    "EntityAddressSnapshotDestinationError",
    "PreparedEntityAddressSnapshotDestination",
    "activate_entity_address_archive_destination",
    "prepare_entity_address_archive_destination",
]
