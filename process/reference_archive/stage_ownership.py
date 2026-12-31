# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Stage ownership verification, storage sealing, legacy CMS checks, and manifest validation."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from dataclasses import replace
from typing import Any
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.dialects import postgresql

from db import models
from process import entity_address_snapshot_receipt as catalog_identity
from process.geo_source_archive import has_compatible_geo_indexes
from process.mrf_address_publication import STAGE_TABLE, validate_canonical_closure
from process.reference_family_dictionary import (
    _DRUG_EFFECT_MODELS,
    _ownership_spec,
    validate_claims_dictionary_closure,
    validate_prescription_dictionary_closure,
    validate_reference_dictionary_effects,
)

from .catalog_utils import (
    _canonical_json,
    _family_manifest,
    _lock_family,
    _quoted,
    _require_transaction,
    _schema_name,
    _table_receipt,
)
from .compat import archive_attr, archive_override
from .manifests import _manifest_family_spec, validate_reference_family_manifest
from .models import (
    _IDENTIFIER,
    _OWNED_SEQUENCES,
    ReferenceFamilyArchiveError,
    ReferenceFamilyManifest,
    ReferenceFamilySpec,
    ReferenceFamilyStageOwnership,
    ReferenceTableReceipt,
    reference_family_spec,
    reference_family_stage_schema,
)
from .source_capture import _native_model_copy_driver


def model_family_roles(roles: Any = None) -> tuple[str, tuple[str, ...]]:
    """Read configured administrative role names without inspecting database identities."""
    identifier_re = archive_override("_IDENTIFIER", _IDENTIFIER)
    if roles is None:
        from process.source_profile_result_pins import load_role_policy

        owner, readers = load_role_policy()
    else:
        owner = roles.owner_role
        readers = (roles.publisher_role, *roles.runtime_roles)
    if not isinstance(owner, str) or not identifier_re.fullmatch(owner):
        raise ReferenceFamilyArchiveError("native model owner role declaration is required")
    readers = tuple(dict.fromkeys((owner, *readers)))
    if not readers or any(
        not isinstance(role, str) or not identifier_re.fullmatch(role) or len(role.encode()) > 63 for role in readers
    ):
        raise ReferenceFamilyArchiveError("native model reader role declaration is invalid")
    return owner, readers


def _model_family_names(ownership: Any) -> tuple[str, ...]:
    identifier_re = archive_override("_IDENTIFIER", _IDENTIFIER)
    names = getattr(ownership, "relation_names", None)
    if names is None:
        names = tuple(name for name, _legacy in ownership.relation_oids)
    names = tuple(names)
    if ownership.importer_id == "mrf" and STAGE_TABLE not in names:
        names = (*names, STAGE_TABLE)
    if not names or len(set(names)) != len(names) or any(not identifier_re.fullmatch(name) for name in names):
        raise ReferenceFamilyArchiveError("native model family declaration differs")
    return names


async def _require_model_family_namespace(
    session: Any,
    ownership: Any,
    schema: str,
    local_pairs: tuple[tuple[str, int | None], ...],
) -> None:
    schema_oid_fn = archive_override("_schema_oid", _schema_oid)
    owned_sequences_fn = archive_override("_owned_sequences", _owned_sequences)
    namespace_relations_fn = archive_override("_namespace_relations", _namespace_relations)
    local_sequences = await owned_sequences_fn(session, await schema_oid_fn(session, schema), include_identity=True)
    sequence_names = getattr(ownership, "sequence_names", None)
    if sequence_names is None:
        sequence_names = tuple(
            (name, table, column) for name, _legacy, table, column in getattr(ownership, "sequence_oids", ())
        )
    owned_sequences = {(name, table, column) for name, _oid, table, column in local_sequences}
    family_tables = {name for name, _oid in local_pairs}
    # A migrated table owns its serial or identity sequence by name; each must belong to a family column.
    if any(table not in family_tables for _name, table, _column in owned_sequences) or not (
        set(sequence_names) <= owned_sequences
    ):
        raise ReferenceFamilyArchiveError("native model sequence declaration differs")
    expected = {oid for _name, oid in local_pairs} | {oid for _name, oid, _table, _column in local_sequences}
    for relation in await namespace_relations_fn(session, await schema_oid_fn(session, schema)):
        kind = relation["relkind"].decode() if isinstance(relation["relkind"], bytes) else relation["relkind"]
        if not (
            (kind in {"r", "S"} and relation["oid"] in expected)
            or (kind == "i" and relation["index_table_oid"] in expected)
        ):
            raise ReferenceFamilyArchiveError("native model namespace contains an unexpected relation")


async def seal_model_family_storage(
    session: Any,
    ownership: Any,
    legacy_owner: Any = None,
    *,
    require_empty: bool = False,
    roles: Any = None,
    freeze_schema: bool = True,
) -> None:
    """Close named candidate writes using the existing configured administrative freeze."""
    from process.provider_directory_generic_source_provision import freeze_fhir_source_snapshot

    roles_fn = archive_override("model_family_roles", model_family_roles)
    relation_oid_fn = archive_attr("_relation_oid")
    driver_fn = archive_override("_native_model_copy_driver", _native_model_copy_driver)
    _require_transaction(session)
    if type(freeze_schema) is not bool:
        raise ReferenceFamilyArchiveError("native model freeze phase is invalid")
    owner, readers = roles_fn(roles)
    schema = _schema_name(ownership.schema_name)
    names = _model_family_names(ownership)
    local_pairs = tuple([(name, await relation_oid_fn(session, schema, name)) for name in names])
    if any(oid is None for _name, oid in local_pairs):
        raise ReferenceFamilyArchiveError("native model family is incomplete")
    for name, _oid in local_pairs:
        if require_empty and await session.scalar(
            text(f"SELECT EXISTS(SELECT 1 FROM {_quoted(schema)}.{_quoted(name)})")
        ):
            raise ReferenceFamilyArchiveError("native model heap is not empty")
    await _require_model_family_namespace(session, ownership, schema, local_pairs)
    driver = await driver_fn(session, ("execute", "fetch", "fetchval"))
    await driver.execute(f"ALTER SCHEMA {_quoted(schema)} OWNER TO {_quoted(owner)}")
    await freeze_fhir_source_snapshot(
        driver,
        schema,
        namespace_owner=owner,
        reader_roles=readers,
        application_roles=(),
        relation_names=None if freeze_schema else names,
        freeze_schema=freeze_schema,
    )


async def _rebase_mrf_sequences(
    session: Any,
    stage_schema: str,
    *,
    ownership: ReferenceFamilyStageOwnership | None = None,
) -> None:
    """Rebase restored MRF sequences only after checking their frozen OIDs."""
    rebase_fn = archive_override("_rebase_owned_sequences", _rebase_owned_sequences)
    await rebase_fn(session, stage_schema, "mrf", ownership=ownership)


async def _rebase_owned_sequences(
    session: Any,
    stage_schema: str,
    importer_id: str,
    *,
    ownership: ReferenceFamilyStageOwnership | None = None,
) -> None:
    """Set cloned sequence state from frozen rows, without consulting mutable sequences."""
    lock_family_fn = archive_override("_lock_family", _lock_family)
    verify_ownership_fn = archive_override(
        "verify_reference_family_stage_ownership", verify_reference_family_stage_ownership
    )
    owned_sequences_map = archive_override("_OWNED_SEQUENCES", _OWNED_SEQUENCES)
    sequence_oid_by_name: dict[str, str] = {}
    if ownership is not None:
        _require_transaction(session)
        if ownership.importer_id != importer_id or ownership.schema_name != stage_schema:
            raise ReferenceFamilyArchiveError("reference family sequence ownership scope differs")
        await lock_family_fn(
            session,
            stage_schema,
            archive_override("_ownership_spec", _ownership_spec)(ownership).archive_names,
            "ACCESS EXCLUSIVE",
        )
        # Reading each sequence retains a relation lock; verify the locked OIDs before nontransactional setval.
        for name, _oid, _table, _column in ownership.sequence_oids:
            await session.execute(text(f"SELECT last_value FROM {_quoted(stage_schema)}.{_quoted(name)}"))
            sequence_oid_by_name[name] = f"{_quoted(stage_schema)}.{_quoted(name)}"
        ownership = await verify_ownership_fn(session, ownership)
    for sequence_name, table_name, column_name in owned_sequences_map.get(importer_id, ()):
        maximum_value = await session.scalar(
            text(f"SELECT max({_quoted(column_name)})::bigint FROM {_quoted(stage_schema)}.{_quoted(table_name)}")
        )
        sequence_value = max(int(maximum_value), 1) if maximum_value is not None else 1
        await session.execute(
            text("SELECT pg_catalog.setval(CAST(:sequence AS regclass), :value, :called)"),
            {
                "sequence": sequence_oid_by_name[sequence_name] if ownership else f"{stage_schema}.{sequence_name}",
                "value": sequence_value,
                "called": maximum_value is not None and maximum_value >= 1,
            },
        )


async def _schema_oid(session: Any, schema_name: str) -> int:
    value = await session.scalar(
        text("SELECT oid FROM pg_catalog.pg_namespace WHERE nspname=:schema_name"),
        {"schema_name": schema_name},
    )
    if type(value) is not int or value <= 0:
        raise ReferenceFamilyArchiveError("reference family owned schema is unavailable")
    return value


async def _namespace_relations(session: Any, schema_oid: int) -> list[Mapping[str, Any]]:
    return list(
        (
            await session.execute(
                text(
                    "SELECT relation.oid, relation.relname, relation.relkind::text AS relkind, "
                    "indexed.indrelid AS index_table_oid FROM pg_catalog.pg_class AS relation "
                    "LEFT JOIN pg_catalog.pg_index AS indexed ON indexed.indexrelid=relation.oid "
                    "WHERE relation.relnamespace=:schema_oid ORDER BY relation.oid"
                ),
                {"schema_oid": schema_oid},
            )
        ).mappings()
    )


async def _owned_sequences(
    session: Any,
    schema_oid: int,
    *,
    include_identity: bool = False,
) -> tuple[tuple[str, int, str, str], ...]:
    dependency = "dependency.deptype IN ('a','i')" if include_identity else "dependency.deptype='a'"
    sequence_rows = list(
        (
            await session.execute(
                text(
                    "SELECT sequence.relname AS sequence_name, sequence.oid AS sequence_oid, "
                    "owner_table.relname AS table_name, owner_column.attname AS column_name "
                    "FROM pg_catalog.pg_class AS sequence "
                    "JOIN pg_catalog.pg_depend AS dependency "
                    "ON dependency.classid='pg_class'::regclass "
                    "AND dependency.objid=sequence.oid AND dependency.objsubid=0 "
                    "AND dependency.refclassid='pg_class'::regclass "
                    f"AND {dependency} "
                    "JOIN pg_catalog.pg_class AS owner_table "
                    "ON owner_table.oid=dependency.refobjid "
                    "JOIN pg_catalog.pg_attribute AS owner_column "
                    "ON owner_column.attrelid=owner_table.oid "
                    "AND owner_column.attnum=dependency.refobjsubid "
                    "WHERE sequence.relnamespace=:schema_oid AND sequence.relkind='S' "
                    "ORDER BY sequence.relname"
                ),
                {"schema_oid": schema_oid},
            )
        ).mappings()
    )
    return tuple(
        (
            str(sequence_record["sequence_name"]),
            int(sequence_record["sequence_oid"]),
            str(sequence_record["table_name"]),
            str(sequence_record["column_name"]),
        )
        for sequence_record in sequence_rows
    )


async def capture_reference_family_stage_ownership(
    session: Any,
    *,
    importer_id: str,
    dataset_id: UUID,
) -> ReferenceFamilyStageOwnership:
    """Capture exact OIDs only for a complete, otherwise empty owned schema."""
    spec_fn = archive_override("reference_family_spec", reference_family_spec)
    capture_model_fn = archive_override("capture_model_family_stage_ownership", capture_model_family_stage_ownership)
    _require_transaction(session)
    spec = spec_fn(importer_id)
    return await capture_model_fn(session, spec, dataset_id)


def _require_model_family_spec(spec: ReferenceFamilySpec) -> None:
    identifier_re = archive_override("_IDENTIFIER", _IDENTIFIER)
    if (
        not isinstance(spec, ReferenceFamilySpec)
        or not spec.model_types
        or len(set(spec.table_names)) != len(spec.table_names)
        or any(identifier_re.fullmatch(table_name) is None for table_name in spec.table_names)
    ):
        raise ReferenceFamilyArchiveError("reference family model declaration is invalid")


async def capture_model_family_stage_ownership(
    session: Any,
    spec: ReferenceFamilySpec,
    dataset_id: UUID,
    *,
    include_identity: bool = False,
) -> ReferenceFamilyStageOwnership:
    """Capture a complete UUID-owned model stage without registering a family."""
    capture_fn = archive_override("_capture_model_family_ownership", _capture_model_family_ownership)
    _require_transaction(session)
    _require_model_family_spec(spec)
    if include_identity:
        return await capture_fn(session, spec, dataset_id, include_identity=True)
    return await capture_fn(session, spec, dataset_id)


async def _capture_model_family_ownership(
    session: Any,
    spec: ReferenceFamilySpec,
    dataset_id: UUID,
    *,
    include_identity: bool = False,
) -> ReferenceFamilyStageOwnership:
    """Capture installed model storage without adding an importer registry entry."""
    _require_transaction(session)
    schema_name = archive_override("reference_family_stage_schema", reference_family_stage_schema)(dataset_id)
    schema_oid = await archive_override("_schema_oid", _schema_oid)(session, schema_name)
    relation_oids: list[tuple[str, int]] = []
    for table_name in sorted(spec.table_names):
        relation_oid = await archive_attr("_relation_oid")(session, schema_name, table_name)
        if relation_oid is None:
            raise ReferenceFamilyArchiveError("reference family owned relation is missing")
        relation_oids.append((table_name, relation_oid))
    owned_oids = {oid for _, oid in relation_oids}
    auxiliary_oid = None
    if spec.importer_id == "mrf" and STAGE_TABLE not in spec.table_names:
        auxiliary_oid = await archive_attr("_relation_oid")(session, schema_name, STAGE_TABLE)
        if auxiliary_oid is None:
            raise ReferenceFamilyArchiveError("MRF canonical auxiliary relation is missing")
        owned_oids.add(auxiliary_oid)
    sequence_oids = await archive_override("_owned_sequences", _owned_sequences)(
        session, schema_oid, include_identity=include_identity
    )
    expected_sequences = archive_override("_expected_model_family_sequences", _expected_model_family_sequences)(
        spec, include_identity=include_identity
    )
    if (
        tuple((name, table_name, column_name) for name, _, table_name, column_name in sequence_oids)
        != expected_sequences
    ):
        raise ReferenceFamilyArchiveError("reference family owned sequence set is invalid")
    owned_sequence_oids = {sequence_oid for _, sequence_oid, _, _ in sequence_oids}
    for relation_row in await archive_override("_namespace_relations", _namespace_relations)(session, schema_oid):
        kind = relation_row["relkind"]
        if isinstance(kind, bytes):
            kind = kind.decode("ascii")
        relation_oid = int(relation_row["oid"])
        if kind == "r" and relation_oid in owned_oids:
            continue
        if kind == "i" and int(relation_row["index_table_oid"] or 0) in owned_oids:
            continue
        if kind == "S" and relation_oid in owned_sequence_oids:
            continue
        raise ReferenceFamilyArchiveError("reference family owned schema contains an unexpected relation")
    return ReferenceFamilyStageOwnership(
        spec.importer_id,
        dataset_id,
        schema_name,
        schema_oid,
        tuple(relation_oids),
        sequence_oids,
        auxiliary_oid,
    )


def _expected_model_family_sequences(
    spec: ReferenceFamilySpec, *, include_identity: bool
) -> tuple[tuple[str, str, str], ...]:
    """Keep declared serials and optional native identities in one exact inventory."""
    owned_sequences_map = archive_override("_OWNED_SEQUENCES", _OWNED_SEQUENCES)
    expected_sequences = owned_sequences_map.get(spec.importer_id, ())
    if include_identity:
        expected_sequences = tuple(
            sorted(
                (
                    *expected_sequences,
                    *(
                        (f"{model.__tablename__}_{column.name}_seq", model.__tablename__, column.name)
                        for model in spec.model_types
                        for column in model.__table__.columns
                        if column.identity is not None
                    ),
                )
            )
        )
    return expected_sequences


async def verify_reference_family_stage_ownership(
    session: Any,
    ownership: ReferenceFamilyStageOwnership,
) -> ReferenceFamilyStageOwnership:
    """Recheck a local owner token against current catalog identities."""
    verify_model_fn = archive_override("verify_model_family_stage_ownership", verify_model_family_stage_ownership)
    _require_transaction(session)
    if not isinstance(ownership, ReferenceFamilyStageOwnership):
        raise ReferenceFamilyArchiveError("reference family stage ownership is invalid")
    return await verify_model_fn(session, archive_override("_ownership_spec", _ownership_spec)(ownership), ownership)


async def verify_model_family_stage_ownership(
    session: Any,
    spec: ReferenceFamilySpec,
    ownership: ReferenceFamilyStageOwnership,
    *,
    include_identity: bool = False,
) -> ReferenceFamilyStageOwnership:
    """Recheck exact model, heap and sequence custody in the caller transaction."""
    capture_model_fn = archive_override("capture_model_family_stage_ownership", capture_model_family_stage_ownership)
    _require_transaction(session)
    _require_model_family_spec(spec)
    if not isinstance(ownership, ReferenceFamilyStageOwnership):
        raise ReferenceFamilyArchiveError("reference family stage ownership is invalid")
    observed = await capture_model_fn(session, spec, ownership.dataset_id, include_identity=include_identity)
    if (
        observed.importer_id != ownership.importer_id
        or observed.schema_name != ownership.schema_name
        or tuple(name for name, _ in observed.relation_oids) != tuple(name for name, _ in ownership.relation_oids)
        or tuple((name, table, column) for name, _oid, table, column in observed.sequence_oids)
        != tuple((name, table, column) for name, _oid, table, column in ownership.sequence_oids)
    ):
        raise ReferenceFamilyArchiveError("reference family stage declaration differs")
    return observed


def _is_legacy_cms_manifest(manifest: ReferenceFamilyManifest) -> bool:
    return manifest.importer_id == "cms-doctors" and len(manifest.tables) == 2


def _has_matching_manifest_stage_tables(
    manifest: ReferenceFamilyManifest,
    tables: tuple[ReferenceTableReceipt, ...],
) -> bool:
    if manifest.importer_id == "geo":
        return has_compatible_geo_indexes(manifest, tables)
    if not _is_legacy_cms_manifest(manifest):
        return tables == manifest.tables or _has_compatible_cms_group_indexes(manifest, tables)
    return (
        len(tables) == 3
        and tables[:2] == manifest.tables
        and tables[2].model_name == "CMSDoctorGroupSite"
        and tables[2].table_name == "cms_doctor_group_site"
        and tables[2].row_count == 0
    )


def _has_compatible_cms_group_indexes(
    manifest: ReferenceFamilyManifest,
    tables: tuple[ReferenceTableReceipt, ...],
) -> bool:
    """Allow only the reviewed address-index addition on an otherwise exact CMS family."""
    if manifest.importer_id != "cms-doctors" or len(manifest.tables) != 3 or len(tables) != 3:
        return False
    if tables[:2] != manifest.tables[:2]:
        return False
    expected, observed = manifest.tables[2], tables[2]
    expected_fields, observed_fields = expected.as_dict(), observed.as_dict()
    expected_fields.pop("schema_sha256")
    observed_fields.pop("schema_sha256")
    return expected_fields == observed_fields and any(
        (expected.schema_sha256, observed.schema_sha256) == hashes for hashes in _cms_group_index_schema_hashes()
    )


def _has_matching_family_manifest(manifest: ReferenceFamilyManifest, observed: ReferenceFamilyManifest) -> bool:
    """Keep exact manifest identity except the reviewed CMS and Geo index transitions."""
    expected_fields, observed_fields = manifest.as_dict(), observed.as_dict()
    if manifest.importer_id == "geo" and not has_compatible_geo_indexes(manifest, observed.tables):
        return False
    if manifest.importer_id == "geo" or _has_compatible_cms_group_indexes(manifest, observed.tables):
        observed_fields["tables"] = expected_fields["tables"]
        observed_fields["schema_sha256"] = expected_fields["schema_sha256"]
    return expected_fields == observed_fields


def _cms_group_index_schema_hashes() -> Iterator[tuple[str, ...]]:
    """Pair exact old/new catalog digests, retaining each PostgreSQL constraint shape."""
    columns = _legacy_cms_group_columns()
    for constraints in _cms_group_constraint_orders(columns):
        yield tuple(
            catalog_identity._canonical_digest(
                {
                    "table_name": "cms_doctor_group_site",
                    "columns": columns,
                    "constraints": constraints,
                    "indexes": sorted(indexes, key=_canonical_json),
                }
            )
            for indexes in (_legacy_cms_group_indexes()[:3], _legacy_cms_group_indexes())
        )


def _cms_group_constraint_orders(columns: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], ...]:
    """Retain exact catalog order under C and en_US collations without rehashing archives."""
    not_null_constraints = _legacy_cms_group_constraints(columns, [{"contype": "n"}])
    return (
        _legacy_cms_group_constraints(columns, []),
        sorted(not_null_constraints, key=lambda entry: (entry["contype"], entry["key_columns"])),
        sorted(not_null_constraints, key=lambda entry: (entry["contype"], entry["key_columns"].strip("{}"))),
    )


def _legacy_cms_group_columns() -> list[dict[str, Any]]:
    """Describe the synthesized group's columns from the trusted model."""
    columns = []
    for position, column in enumerate(models.CMSDoctorGroupSite.__table__.columns, 1):
        type_name = str(column.type.compile(dialect=postgresql.dialect())).lower()
        type_name = type_name.replace("varchar", "character varying")
        is_collatable = type_name == "text" or type_name.startswith("character varying")
        columns.append(
            {
                "attnum": position,
                "attname": column.name,
                "type": type_name,
                "attnotnull": not column.nullable,
                "attgenerated": "",
                "attidentity": "",
                "collation_schema": "pg_catalog" if is_collatable else None,
                "collation_name": "default" if is_collatable else None,
                "default_expression": None,
            }
        )
    return columns


def _legacy_cms_group_constraints(
    columns: list[dict[str, Any]],
    constraints: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Describe the primary key and version-dependent NOT NULL catalog entries."""
    # PostgreSQL 18 also exposes NOT NULL constraints; column identity above
    # verifies their semantics on earlier supported PostgreSQL versions.
    expected_constraints: list[dict[str, Any]] = [
        {
            "contype": "p",
            "condeferrable": False,
            "condeferred": False,
            "convalidated": True,
            "key_columns": "{1}",
            "referenced_columns": None,
            "referenced_table": None,
            "referenced_in_archive_schema": None,
            "check_expression": None,
        }
    ]
    if any(constraint["contype"] == "n" for constraint in constraints):
        expected_constraints.extend(
            {
                **expected_constraints[0],
                "contype": "n",
                "key_columns": "{" + str(column["attnum"]) + "}",
            }
            for column in columns
            if column["attnotnull"]
        )
    return expected_constraints


def _legacy_cms_group_indexes() -> list[dict[str, Any]]:
    """Describe the reviewed primary key and three lookup indexes."""
    indexes = []
    for attribute, is_primary, opclass, is_collatable in (
        (1, True, "int8_ops", False),
        (2, False, "int8_ops", False),
        (4, False, "text_ops", True),
        (5, False, "text_ops", True),
    ):
        indexes.append(
            {
                "indisunique": is_primary,
                "indisprimary": is_primary,
                "indimmediate": True,
                "indisvalid": True,
                "indnkeyatts": 1,
                "indnatts": 1,
                "method": "btree",
                "predicate": None,
                "expressions": None,
                "keys": str(attribute),
                "options": "0",
                "key_attributes": [
                    {
                        "position": 0,
                        "attribute_number": attribute,
                        "collation_schema": "pg_catalog" if is_collatable else None,
                        "collation_name": "default" if is_collatable else None,
                        "opclass_schema": "pg_catalog",
                        "opclass_name": opclass,
                    }
                ],
            }
        )
    return indexes


async def _require_legacy_cms_group_schema(session: Any, schema_name: str) -> None:
    """Reject synthesized empty tables whose schema differs from the trusted model."""
    relation_oid_fn = archive_attr("_relation_oid")
    relation_oid = await relation_oid_fn(session, schema_name, models.CMSDoctorGroupSite.__tablename__)
    if relation_oid is None:
        raise ReferenceFamilyArchiveError("legacy CMS synthesized group schema differs")
    columns = _legacy_cms_group_columns()
    observed_columns = await catalog_identity._catalog_columns(session, relation_oid)
    constraints = await catalog_identity._catalog_constraints(session, relation_oid, schema_name)
    for constraint in constraints:
        if isinstance(constraint["contype"], bytes):
            constraint["contype"] = constraint["contype"].decode("ascii")
    expected_constraints = _legacy_cms_group_constraints(columns, constraints)
    observed_indexes = await catalog_identity._catalog_indexes(session, relation_oid)
    known_indexes = _legacy_cms_group_indexes()
    if (
        observed_columns != columns
        or sorted(map(_canonical_json, constraints)) != sorted(map(_canonical_json, expected_constraints))
        or sorted(map(_canonical_json, observed_indexes))
        not in (sorted(map(_canonical_json, known_indexes[:3])), sorted(map(_canonical_json, known_indexes)))
    ):
        raise ReferenceFamilyArchiveError("legacy CMS synthesized group schema differs")


async def _validate_stage_family_closure(
    session: Any,
    *,
    ownership: ReferenceFamilyStageOwnership,
    spec: ReferenceFamilySpec,
    validated: ReferenceFamilyManifest,
    observed: ReferenceFamilyManifest,
) -> tuple[ReferenceTableReceipt, ...]:
    if spec.importer_id == "mrf" and STAGE_TABLE in spec.table_names:
        await _validate_stage_canonical_closure(session, ownership, validated)
    if spec.importer_id == "claims-pricing":
        await archive_override("validate_claims_dictionary_closure", validate_claims_dictionary_closure)(
            session, ownership.schema_name
        )
    if spec.importer_id == "drug-claims":
        await validate_prescription_dictionary_closure(session, ownership.schema_name)
        if archive_override("_ownership_spec", _ownership_spec)(ownership).model_types != spec.model_types:
            await validate_reference_dictionary_effects(session, ownership)
            table_receipt_fn = archive_override("_table_receipt", _table_receipt)
            return (
                *observed.tables,
                *tuple(
                    [
                        await table_receipt_fn(
                            session, importer_id=spec.importer_id, schema_name=ownership.schema_name, model_type=model
                        )
                        for model in _DRUG_EFFECT_MODELS
                    ]
                ),
            )
    return observed.tables


async def _validate_stage_manifest(
    session: Any,
    *,
    ownership: ReferenceFamilyStageOwnership,
    manifest: ReferenceFamilyManifest,
) -> tuple[ReferenceTableReceipt, ...]:
    """Require restored models, accounting and family closure to match the sealed manifest."""
    validated = archive_override("validate_reference_family_manifest", validate_reference_family_manifest)(manifest)
    if validated.importer_id != ownership.importer_id:
        raise ReferenceFamilyArchiveError("reference family stage scope differs")
    is_legacy_cms = archive_override("_is_legacy_cms_manifest", _is_legacy_cms_manifest)(validated)
    spec = (
        archive_override("_ownership_spec", _ownership_spec)(ownership)
        if is_legacy_cms
        else archive_override("_manifest_family_spec", _manifest_family_spec)(validated.as_dict())
    )
    if spec.importer_id == "nucc":
        await archive_override("validate_nucc_reference_set", validate_nucc_reference_set)(session, ownership=ownership)
    observed = await archive_override("_family_manifest", _family_manifest)(
        session,
        spec=spec,
        schema_name=ownership.schema_name,
        source_metadata=validated.source_metadata,
        dependencies=validated.dependencies,
        auxiliary=validated.auxiliary,
        source_serving_generation=validated.source_serving_generation,
    )
    observed = replace(
        observed,
        source_capture_contract=validated.source_capture_contract,
        publication_authority=validated.publication_authority,
    )
    if is_legacy_cms:
        if not _has_matching_manifest_stage_tables(validated, observed.tables):
            raise ReferenceFamilyArchiveError("reference family restored stage differs")
        await archive_override("_require_legacy_cms_group_schema", _require_legacy_cms_group_schema)(
            session, ownership.schema_name
        )
    elif not _has_matching_family_manifest(validated, observed):
        raise ReferenceFamilyArchiveError("reference family restored stage differs")
    return await _validate_stage_family_closure(
        session, ownership=ownership, spec=spec, validated=validated, observed=observed
    )


async def _validate_stage_canonical_closure(
    session: Any,
    ownership: ReferenceFamilyStageOwnership,
    manifest: ReferenceFamilyManifest,
) -> None:
    """Recheck canonical closure against the restored stage's recorded raw accounting."""
    validate_closure_fn = archive_override("validate_canonical_closure", validate_canonical_closure)
    await validate_closure_fn(
        session,
        "mrf",
        ownership.schema_name,
        lambda schema, name: f"{_quoted(schema)}.{_quoted(name)}",
        address_coverage=(manifest.auxiliary or {}).get("address_coverage"),
    )


async def validate_nucc_reference_set(session: Any, *, ownership: ReferenceFamilyStageOwnership) -> dict[str, Any]:
    """Check the complete indexed taxonomy once, without fetching or encoding rows."""
    verify_ownership_fn = archive_override(
        "verify_reference_family_stage_ownership", verify_reference_family_stage_ownership
    )
    spec_fn = archive_override("reference_family_spec", reference_family_spec)
    validate_table_set_fn = archive_override("_validate_nucc_table_set", _validate_nucc_table_set)
    _require_transaction(session)
    if not isinstance(ownership, ReferenceFamilyStageOwnership) or ownership.importer_id != "nucc":
        raise ReferenceFamilyArchiveError("NUCC set ownership is invalid")
    ownership = await verify_ownership_fn(session, ownership)
    model = spec_fn("nucc").model_types[0]
    return await validate_table_set_fn(session, ownership.schema_name, model.__tablename__)


async def _validate_nucc_table_set(session: Any, schema_name: str, table_name: str) -> dict[str, Any]:
    """Share one indexed aggregate validator between native and received NUCC candidates."""
    spec_fn = archive_override("reference_family_spec", reference_family_spec)
    model = spec_fn("nucc").model_types[0]
    relation = f"{_quoted(schema_name)}.{_quoted(table_name)}"
    text_bytes = " + ".join(
        f"COALESCE(octet_length({_quoted(column.name)}),0)::bigint"
        for column in model.__table__.columns
        if column.name != "int_code"
    )
    census_by_field = (
        (
            await session.execute(
                text(
                    f"SELECT count(*)::bigint AS row_count, count(DISTINCT code)::bigint AS distinct_codes, "
                    "count(*) FILTER (WHERE code IS NULL OR code !~ '^[A-Z0-9]{10}$' OR int_code IS NULL)::bigint AS invalid, "
                    f"COALESCE(sum(36 + 2 * ({text_bytes})),0)::bigint AS csv_upper_bound FROM {relation}"
                )
            )
        )
        .mappings()
        .one()
    )
    count = census_by_field["row_count"]
    invalid = census_by_field["invalid"]
    upper_bound = census_by_field["csv_upper_bound"]
    if (
        type(count) is not int
        or not 1 <= count <= 10_000
        or census_by_field["distinct_codes"] != count
        or invalid != 0
        or type(upper_bound) is not int
        or not 0 < upper_bound <= 8 * 1024**2
    ):
        raise ReferenceFamilyArchiveError("NUCC indexed set is invalid or exceeds its bounds")
    return {"contract": "nucc-indexed-set.v1", "row_count": count, "csv_upper_bound": upper_bound}
