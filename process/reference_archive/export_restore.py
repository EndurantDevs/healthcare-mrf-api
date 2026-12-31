# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Stage cleanup, source export, model heap DDL, and restore completion."""

from __future__ import annotations

import asyncio
import importlib
import re
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import replace
from typing import Any
from uuid import UUID

from sqlalchemy import DefaultClause, MetaData, Sequence, Table, text
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateSequence, CreateTable

from db import models
from process.geo_source_archive import create_model_family_archive_schema
from process.mrf_address_publication import STAGE_TABLE, _clone_model_table
from process.provider_quality_parts.table_helpers import _index_name_for_table
from process.reference_family_composition import _is_model_projection_equal
from process.reference_family_dictionary import (
    _ownership_spec,
    prepare_reference_dictionary_effects,
    reference_family_receive_spec,
)
from process.reference_family_model_indexes import _create_model_indexes, complete_model_family_stage

from .catalog_utils import (
    _bounded_capture,
    _lock_family,
    _lock_source_family,
    _quoted,
    _require_transaction,
    _schema_digest,
    _schema_name,
    _table_receipt,
)
from .compat import archive_logger, archive_override
from .manifests import _manifest_family_spec
from .models import (
    _OWNED_SEQUENCES,
    _SNAPSHOT,
    IMMUTABLE_NUCC_SOURCE_CAPTURE_CONTRACT,
    ReferenceFamilyArchiveError,
    ReferenceFamilyManifest,
    ReferenceFamilyPreparedSource,
    ReferenceFamilySourceCapture,
    ReferenceFamilySourceCopy,
    ReferenceFamilySpec,
    ReferenceFamilyStageCapture,
    ReferenceFamilyStageOwnership,
    reference_family_spec,
    reference_family_stage_schema,
)
from .source_capture import (
    _capture_reference_family_source,
    _clone_source,
    _native_model_copy_driver,
    _require_native_source_copy,
)
from .stage_ownership import (
    _capture_model_family_ownership,
    _expected_model_family_sequences,
    _require_model_family_spec,
    _validate_stage_manifest,
    capture_model_family_stage_ownership,
    model_family_roles,
    validate_nucc_reference_set,
    verify_model_family_stage_ownership,
    verify_reference_family_stage_ownership,
)


async def cleanup_reference_family_stage(
    session: Any,
    ownership: ReferenceFamilyStageOwnership,
) -> None:
    """Drop only an unchanged UUID-owned stage using restrictive DDL."""
    cleanup_model_fn = archive_override("cleanup_model_family_stage", cleanup_model_family_stage)
    ownership_spec_fn = archive_override("_ownership_spec", _ownership_spec)
    await cleanup_model_fn(session, ownership_spec_fn(ownership), ownership)


async def cleanup_model_family_stage(
    session: Any,
    spec: ReferenceFamilySpec,
    ownership: ReferenceFamilyStageOwnership,
    *,
    include_identity: bool = False,
) -> None:
    """Restrictively retire only the unchanged, complete UUID-owned model stage."""
    _require_transaction(session)
    _require_model_family_spec(spec)
    if not isinstance(ownership, ReferenceFamilyStageOwnership):
        raise ReferenceFamilyArchiveError("reference family stage ownership is invalid")
    if (
        ownership.importer_id != spec.importer_id
        or ownership.schema_name
        != archive_override("reference_family_stage_schema", reference_family_stage_schema)(ownership.dataset_id)
        or tuple(name for name, _oid in ownership.relation_oids) != tuple(sorted(spec.table_names))
        or tuple((name, table_name, column_name) for name, _oid, table_name, column_name in ownership.sequence_oids)
        != archive_override("_expected_model_family_sequences", _expected_model_family_sequences)(
            spec, include_identity=include_identity
        )
    ):
        raise ReferenceFamilyArchiveError("reference family stage ownership differs")
    cleanup_impl = archive_override("_cleanup_model_family_stage", _cleanup_model_family_stage)
    await cleanup_impl(session, ownership, spec, include_identity=include_identity)


async def _cleanup_model_family_stage(
    session: Any,
    ownership: ReferenceFamilyStageOwnership,
    spec: ReferenceFamilySpec,
    *,
    include_identity: bool = False,
) -> None:
    """Retire the exact model inventory without admitting peer-selected relations."""
    _require_transaction(session)
    current_schema_oid = await session.scalar(
        text("SELECT oid FROM pg_catalog.pg_namespace WHERE nspname=:schema_name"),
        {"schema_name": ownership.schema_name},
    )
    if current_schema_oid is None:
        return
    verify_fn = archive_override("verify_model_family_stage_ownership", verify_model_family_stage_ownership)
    ownership = await verify_fn(session, spec, ownership, include_identity=include_identity)
    relations = ", ".join(f"{_quoted(ownership.schema_name)}.{_quoted(name)}" for name in spec.archive_names)
    # A sealed stage keeps SELECT only, even for its owner; DROP takes its own lock through ownership.
    await session.execute(text("SET LOCAL lock_timeout='1s'"))
    await session.execute(text(f"DROP TABLE {relations} RESTRICT"))
    if int(
        await session.scalar(
            text("SELECT count(*) FROM pg_catalog.pg_class WHERE relnamespace=to_regnamespace(:schema_name)"),
            {"schema_name": ownership.schema_name},
        )
        or 0
    ):
        raise ReferenceFamilyArchiveError("reference family owned schema is not empty")
    await session.execute(text(f"DROP SCHEMA {_quoted(ownership.schema_name)}"))


async def _shielded_cleanup(session_factory: Any, ownership: ReferenceFamilyStageOwnership) -> None:
    cleanup_stage_fn = archive_override("cleanup_reference_family_stage", cleanup_reference_family_stage)

    async def cleanup() -> None:
        """Clean the exact stage in an independent transaction."""
        async with session_factory() as session, session.begin():
            await cleanup_stage_fn(session, ownership)

    task = asyncio.create_task(cleanup())
    is_cancelled = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            is_cancelled = True
    task.result()
    if is_cancelled:
        raise asyncio.CancelledError


async def export_reference_family_archive(
    session_factory: Any,
    *,
    importer_id: str,
    schema_name: str,
    source_metadata: Mapping[str, Any],
    dataset_id: UUID,
    archive_copy: Callable[[ReferenceFamilyStageCapture], Awaitable[None]],
    **source_options: Any,
) -> ReferenceFamilyManifest:
    """Clone, validate, dump, and exactly clean one closed family stage."""
    prepare_fn = archive_override("prepare_reference_family_archive_source", prepare_reference_family_archive_source)
    export_prepared_fn = archive_override(
        "export_prepared_reference_family_archive", export_prepared_reference_family_archive
    )
    shielded_cleanup_fn = archive_override("_shielded_cleanup", _shielded_cleanup)
    if set(source_options) != {"source_copy", "on_precreated", "verify_custody"} or not callable(
        source_options["verify_custody"]
    ):
        raise ReferenceFamilyArchiveError("reference family protected source custody capability is unavailable")
    _require_native_source_copy(source_options["source_copy"], source_options["on_precreated"])
    ownership: ReferenceFamilyStageOwnership | None = None
    try:

        async def retain_prepared_source(_session: Any, _prepared_source: ReferenceFamilyPreparedSource) -> None:
            """The convenience wrapper owns cleanup rather than durable retention."""
            await source_options["verify_custody"](_session, _prepared_source)

        prepared_source = await prepare_fn(
            session_factory,
            importer_id=importer_id,
            schema_name=schema_name,
            source_metadata=source_metadata,
            dataset_id=dataset_id,
            on_prepared=retain_prepared_source,
            source_copy=source_options["source_copy"],
            on_precreated=source_options["on_precreated"],
        )
        ownership = prepared_source.ownership
        await export_prepared_fn(
            session_factory,
            prepared=prepared_source,
            archive_copy=archive_copy,
            verify_custody=source_options["verify_custody"],
        )
    except BaseException:
        if ownership is not None:
            try:
                await shielded_cleanup_fn(session_factory, ownership)
            except asyncio.CancelledError:
                raise
            except Exception:
                archive_logger().exception("reference family stage %s requires manual cleanup", ownership.schema_name)
        raise
    else:
        if ownership is not None:
            await shielded_cleanup_fn(session_factory, ownership)
        return prepared_source.manifest


async def _capture_source_dependencies(
    source_session: Any,
    importer_id: str,
    schema_name: str,
    source_metadata: Mapping[str, Any] | None,
    source_metadata_factory: Callable[[Any], Awaitable[Mapping[str, Any]]] | None,
    dependency_factory: Callable[[Any], Awaitable[Mapping[str, str]]] | None,
) -> tuple[Mapping[str, Any], Mapping[str, str]]:
    """Capture metadata and dependency packages under the original source-family lock."""
    spec_fn = archive_override("reference_family_spec", reference_family_spec)
    bounded_capture_fn = archive_override("_bounded_capture", _bounded_capture)
    lock_source_fn = archive_override("_lock_source_family", _lock_source_family)
    effective_source_metadata = source_metadata
    package_by_dataset: Mapping[str, str] = {}
    if source_metadata_factory is not None or dependency_factory is not None:
        spec = spec_fn(importer_id, canonical=True) if importer_id == "mrf" else spec_fn(importer_id)
        async with bounded_capture_fn(source_session, lock_before_snapshot=importer_id == "facility-anchors"):
            await lock_source_fn(source_session, spec, _schema_name(schema_name))
            if source_metadata_factory is not None:
                effective_source_metadata = await source_metadata_factory(source_session)
            if dependency_factory is not None:
                package_by_dataset = await dependency_factory(source_session)
    if effective_source_metadata is None:
        raise ReferenceFamilyArchiveError("reference family source metadata is required")
    return effective_source_metadata, package_by_dataset


async def prepare_reference_family_archive_source(
    session_factory: Any,
    *,
    importer_id: str,
    schema_name: str,
    source_metadata: Mapping[str, Any] | None,
    dataset_id: UUID,
    on_prepared: Callable[[Any, ReferenceFamilyPreparedSource], Awaitable[None]],
    dependency_factory: Callable[[Any], Awaitable[Mapping[str, str]]] | None = None,
    **source_options: Any,
) -> ReferenceFamilyPreparedSource:
    """Clone once and persist its exact owner before the clone transaction commits."""
    options_fn = archive_override("_source_capture_options", _source_capture_options)
    spec_fn = archive_override("reference_family_spec", reference_family_spec)
    lock_source_fn = archive_override("_lock_source_family", _lock_source_family)
    capture_deps_fn = archive_override("_capture_source_dependencies", _capture_source_dependencies)
    capture_source_fn = archive_override("_capture_reference_family_source", _capture_reference_family_source)
    prepare_clone_fn = archive_override("_prepare_source_clone", _prepare_source_clone)

    source_metadata_factory, source_copy, on_precreated, source_sessions = options_fn(
        session_factory, importer_id, source_options
    )
    async with (
        asyncio.timeout(source_copy.timeout) as deadline,
        source_sessions() as source_session,
        source_session.begin(),
    ):
        await source_session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"))
        if importer_id == "mrf":
            await lock_source_fn(
                source_session,
                spec_fn(importer_id, canonical=True),
                _schema_name(schema_name),
            )
        effective_source_metadata, package_by_dataset = await capture_deps_fn(
            source_session,
            importer_id,
            schema_name,
            source_metadata,
            source_metadata_factory,
            dependency_factory,
        )
        capture = await capture_source_fn(
            source_session,
            importer_id=importer_id,
            schema_name=schema_name,
            source_metadata=effective_source_metadata,
            dependencies=package_by_dataset,
            native_auxiliary=True,
        )
        return await prepare_clone_fn(
            session_factory,
            capture,
            dataset_id,
            on_prepared,
            source_copy,
            on_precreated,
            deadline.when(),
            authorize_creation=source_options.get("authorize_creation"),
        )


def _source_capture_options(
    session_factory: Any,
    importer_id: str,
    source_options: Mapping[str, Any],
) -> tuple[Any, ReferenceFamilySourceCopy, Any, Any]:
    """Fail closed at the shared creation root without changing historical readers."""
    allowed_keys = {
        "source_metadata_factory",
        "source_copy",
        "on_precreated",
        "source_sessions",
        "authorize_creation",
    }
    if set(source_options) - allowed_keys or (
        source_options.get("authorize_creation") is not None and not callable(source_options["authorize_creation"])
    ):
        raise ReferenceFamilyArchiveError("reference family source options are invalid")
    source_copy, on_precreated = source_options.get("source_copy"), source_options.get("on_precreated")
    _require_native_source_copy(source_copy, on_precreated)
    if not isinstance(source_copy, ReferenceFamilySourceCopy):
        raise ReferenceFamilyArchiveError("reference family source COPY capability is unavailable")
    if importer_id == "nucc":
        raise ReferenceFamilyArchiveError("NUCC protected source requires dedicated preparation")
    source_sessions = source_options.get("source_sessions", session_factory)
    if not callable(source_sessions):
        raise ReferenceFamilyArchiveError("reference family source owning session is unavailable")
    return source_options.get("source_metadata_factory"), source_copy, on_precreated, source_sessions


async def _prepare_source_clone(
    session_factory: Any,
    capture: ReferenceFamilySourceCapture,
    dataset_id: UUID,
    on_prepared: Callable[[Any, ReferenceFamilyPreparedSource], Awaitable[None]],
    source_copy: ReferenceFamilySourceCopy,
    on_precreated: Any,
    deadline: float | None,
    authorize_creation: Any = None,
) -> ReferenceFamilyPreparedSource:
    """Commit exact clone custody only with its creation transaction's successful recorder."""
    clone_source_fn = archive_override("_clone_source", _clone_source)
    capture_ownership_fn = archive_override("_capture_model_family_ownership", _capture_model_family_ownership)
    validate_stage_fn = archive_override("_validate_stage_manifest", _validate_stage_manifest)
    stage_schema = archive_override("reference_family_stage_schema", reference_family_stage_schema)(dataset_id)
    async with session_factory() as clone_session, clone_session.begin():
        await clone_source_fn(
            clone_session,
            capture,
            stage_schema,
            source_copy=source_copy,
            deadline=deadline,
            on_precreated=on_precreated,
            authorize_creation=authorize_creation,
        )
        ownership = await capture_ownership_fn(
            clone_session,
            archive_override("_manifest_family_spec", _manifest_family_spec)(capture.manifest.as_dict()),
            dataset_id,
        )
        prepared = ReferenceFamilyPreparedSource(capture.manifest, ownership)
        await validate_stage_fn(clone_session, ownership=ownership, manifest=capture.manifest)
        await on_prepared(clone_session, prepared)
        return prepared


async def prepare_nucc_reference_archive_source(
    session_factory: Any,
    *,
    dataset_id: UUID,
    on_prepared: Callable[[Any, ReferenceFamilyPreparedSource], Awaitable[None]],
    source_copy: ReferenceFamilySourceCopy,
    source_metadata_factory: Callable[[Any], Awaitable[Mapping[str, Any]]],
    on_precreated: Callable[..., Awaitable[None]] | None = None,
    source_capture_contract_factory: Callable[[Any], Awaitable[str | None]] | None = None,
) -> ReferenceFamilyPreparedSource:
    """Pin a genuine source proof, COPY the model, and persist exact native ownership."""
    capture_source_fn = archive_override("_capture_reference_family_source", _capture_reference_family_source)
    precreate_fn = archive_override("precreate_reference_family_restore", precreate_reference_family_restore)
    copy_nucc_fn = archive_override("_copy_nucc_source_model", _copy_nucc_source_model)
    complete_restore_fn = archive_override("complete_reference_family_restore", complete_reference_family_restore)
    validate_clone_fn = archive_override("_validate_nucc_source_clone", _validate_nucc_source_clone)

    if (
        not isinstance(source_copy, ReferenceFamilySourceCopy)
        or source_copy.max_bytes > 8 * 1024**2
        or source_copy.timeout > 120
        or not callable(source_metadata_factory)
        or not callable(on_prepared)
        or on_precreated is None
        or not callable(on_precreated)
        or (source_capture_contract_factory is not None and not callable(source_capture_contract_factory))
    ):
        raise ReferenceFamilyArchiveError("NUCC source COPY capability is unavailable")
    source_schema = _schema_name(models.NUCCTaxonomy.__table__.schema)
    async with asyncio.timeout(source_copy.timeout) as deadline:
        async with session_factory() as source_session, source_session.begin():
            # The exact SHARE/source-generation fences make source rows immutable
            # through this one transaction's COPY, validation and ownership record.
            metadata_by_field = await source_metadata_factory(source_session)
            source_capture_contract = (
                await source_capture_contract_factory(source_session) if source_capture_contract_factory else None
            )
            if source_capture_contract not in {None, IMMUTABLE_NUCC_SOURCE_CAPTURE_CONTRACT}:
                raise ReferenceFamilyArchiveError("NUCC source capture contract differs")
            capture = await capture_source_fn(
                source_session,
                importer_id="nucc",
                schema_name=source_schema,
                source_metadata=metadata_by_field,
                source_capture_contract=source_capture_contract,
            )
            if capture.manifest.source_serving_generation is None:
                raise ReferenceFamilyArchiveError("NUCC source generation is unavailable")
            ownership = await precreate_fn(source_session, importer_id="nucc", dataset_id=dataset_id)
            await on_precreated(source_session, ownership)
            await copy_nucc_fn(source_session, capture, ownership, source_copy, deadline.when())
            await complete_restore_fn(source_session, ownership)
            prepared = await validate_clone_fn(source_session, capture, ownership)
            await on_prepared(source_session, prepared)
    return prepared


async def _copy_nucc_source_model(
    session: Any,
    capture: ReferenceFamilySourceCapture,
    ownership: ReferenceFamilyStageOwnership,
    source_copy: ReferenceFamilySourceCopy,
    deadline: float | None,
) -> None:
    """Select only fixed model columns from the caller-held source snapshot."""
    spec_fn = archive_override("reference_family_spec", reference_family_spec)
    model = spec_fn("nucc").model_types[0]
    columns = tuple(column.name for column in model.__table__.columns)
    query = (
        "SELECT "
        + ", ".join(_quoted(column) for column in columns)
        + f' FROM {_quoted(capture.schema_name)}.{_quoted(model.__tablename__)} ORDER BY code COLLATE "C"'
    )
    remaining = 0.0 if deadline is None else deadline - archive_override("asyncio", asyncio).get_running_loop().time()
    if remaining <= 0:
        raise TimeoutError("NUCC source COPY deadline expired")
    copied_bytes = await source_copy.copy_rows(
        session,
        query,
        schema_name=ownership.schema_name,
        table_name=model.__tablename__,
        columns=columns,
        max_bytes=source_copy.max_bytes,
        timeout=remaining,
    )
    if type(copied_bytes) is not int or not 0 < copied_bytes <= source_copy.max_bytes:
        raise ReferenceFamilyArchiveError("NUCC source COPY accounting is invalid")


async def _validate_nucc_source_clone(
    session: Any,
    capture: ReferenceFamilySourceCapture,
    ownership: ReferenceFamilyStageOwnership,
) -> ReferenceFamilyPreparedSource:
    """Require indexed model equality before computing the portable clone receipt."""
    spec_fn = archive_override("reference_family_spec", reference_family_spec)
    validate_nucc_fn = archive_override("validate_nucc_reference_set", validate_nucc_reference_set)
    is_equal_fn = archive_override("_is_model_table_equal", _is_model_table_equal)
    table_receipt_fn = archive_override("_table_receipt", _table_receipt)

    model = spec_fn("nucc").model_types[0]
    await validate_nucc_fn(session, ownership=ownership)
    if not await is_equal_fn(
        session,
        model,
        left_schema=capture.schema_name,
        left_name=model.__tablename__,
        right_schema=ownership.schema_name,
        right_name=model.__tablename__,
    ):
        raise ReferenceFamilyArchiveError("NUCC source clone differs from its pinned source")
    table = await table_receipt_fn(session, importer_id="nucc", schema_name=ownership.schema_name, model_type=model)
    manifest = replace(capture.manifest, tables=(table,), schema_sha256=_schema_digest((table,)))
    return ReferenceFamilyPreparedSource(manifest, ownership)


async def export_prepared_reference_family_archive(
    session_factory: Any,
    *,
    prepared: ReferenceFamilyPreparedSource,
    archive_copy: Callable[[ReferenceFamilyStageCapture], Awaitable[None]],
    verify_custody: Callable[..., Awaitable[None]] | None = None,
) -> ReferenceFamilyManifest:
    """Dump only one previously committed frozen clone; never recapture live data."""
    bounded_capture_fn = archive_override("_bounded_capture", _bounded_capture)
    lock_family_fn = archive_override("_lock_family", _lock_family)
    ownership_spec_fn = archive_override("_ownership_spec", _ownership_spec)
    verify_fn = archive_override("verify_reference_family_stage_ownership", verify_reference_family_stage_ownership)
    validate_stage_fn = archive_override("_validate_stage_manifest", _validate_stage_manifest)

    if not isinstance(prepared, ReferenceFamilyPreparedSource):
        raise ReferenceFamilyArchiveError("reference family prepared source is invalid")
    ownership, manifest = prepared.ownership, prepared.manifest
    stage_schema = ownership.schema_name
    importer_id = ownership.importer_id
    if manifest.importer_id != importer_id:
        raise ReferenceFamilyArchiveError("reference family prepared source scope differs")
    async with session_factory() as stage_session, stage_session.begin():
        await stage_session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"))
        async with bounded_capture_fn(stage_session):
            # The frozen clone is read-only for every role, its owner included; a read lock pins its names.
            await lock_family_fn(
                stage_session, stage_schema, ownership_spec_fn(prepared.ownership).archive_names, "ACCESS SHARE"
            )
            if verify_custody is not None:
                await verify_custody(stage_session, prepared)
            ownership = await verify_fn(stage_session, ownership)
            await validate_stage_fn(stage_session, ownership=ownership, manifest=manifest)
            snapshot = (await stage_session.execute(text("SELECT pg_export_snapshot()"))).scalar_one()
            if not isinstance(snapshot, str) or _SNAPSHOT.fullmatch(snapshot) is None:
                raise ReferenceFamilyArchiveError("reference family stage snapshot is invalid")
        await archive_copy(ReferenceFamilyStageCapture(manifest, ownership, snapshot))
    return manifest


async def precreate_reference_family_restore(
    session: Any,
    *,
    importer_id: str,
    dataset_id: UUID,
    canonical: bool = False,
) -> ReferenceFamilyStageOwnership:
    """Create model heaps and sequences for a native data-only restore."""
    spec_fn = archive_override("reference_family_spec", reference_family_spec)
    receive_spec_fn = archive_override("reference_family_receive_spec", reference_family_receive_spec)
    precreate_stage_fn = archive_override("precreate_model_family_stage", precreate_model_family_stage)

    _require_transaction(session)
    spec = spec_fn(importer_id, canonical=canonical)
    if importer_id == "drug-claims":
        spec = receive_spec_fn(importer_id)
    return await precreate_stage_fn(session, spec, dataset_id)


async def precreate_model_family_stage(
    session: Any,
    spec: ReferenceFamilySpec,
    dataset_id: UUID,
    *,
    include_identity: bool = False,
) -> ReferenceFamilyStageOwnership:
    """Create ordinary heaps and owned sequences, deferring indexes and constraints."""
    create_family_fn = archive_override("_create_model_family", _create_model_family)
    capture_stage_fn = archive_override("capture_model_family_stage_ownership", capture_model_family_stage_ownership)

    _require_transaction(session)
    _require_model_family_spec(spec)
    schema_name = archive_override("reference_family_stage_schema", reference_family_stage_schema)(dataset_id)
    await create_family_fn(session, spec, schema_name, create_indexes=False, ordinary_heaps=True)
    return await capture_stage_fn(session, spec, dataset_id, include_identity=include_identity)


async def _is_model_table_equal(
    session: Any,
    model_type: Any,
    *,
    left_schema: str,
    left_name: str,
    right_schema: str,
    right_name: str,
    scope: tuple[str, tuple[str, ...]] | None = None,
    left_predicate: str | None = None,
) -> bool:
    """Compare indexed, isolated model tables exactly without row serialization or hashes."""
    projection_equal_fn = archive_override("_is_model_projection_equal", _is_model_projection_equal)
    _require_transaction(session)
    parameters_by_field: dict[str, Any] = {}
    left = f"{_quoted(left_schema)}.{_quoted(left_name)}"
    right = f"{_quoted(right_schema)}.{_quoted(right_name)}"
    if left_predicate is not None:
        left = f"(SELECT canonical.* FROM {left} canonical {left_predicate})"
    if scope is not None:
        scope_column, scope_values = scope
        if scope_column not in model_type.__table__.c or not isinstance(scope_values, tuple):
            raise ReferenceFamilyArchiveError("set comparison scope differs from the installed model")
        parameters_by_field["scope_values"] = list(scope_values)
        predicate = f"{_quoted(scope_column)}=ANY(CAST(:scope_values AS text[]))"
        left = f"(SELECT * FROM {left} WHERE {predicate})"
        right = f"(SELECT * FROM {right} WHERE {predicate})"
    return await projection_equal_fn(session, model_type, left, right, parameters_by_field)


async def _create_model_family(
    session: Any,
    spec: ReferenceFamilySpec,
    schema_name: str,
    *,
    create_indexes: bool = True,
    ordinary_heaps: bool = False,
    protected_owner_oid: int | None = None,
) -> None:
    """Clone installed model types, optionally as unpartitioned isolated heaps."""
    create_archive_schema_fn = archive_override(
        "create_model_family_archive_schema", create_model_family_archive_schema
    )
    create_heaps_fn = archive_override("_create_model_heaps", _create_model_heaps)
    roles_fn = archive_override("model_family_roles", model_family_roles)

    if await create_archive_schema_fn(session, spec.importer_id, schema_name, protected_owner_oid):
        await create_heaps_fn(session, spec, schema_name, create_indexes=create_indexes, ordinary_heaps=ordinary_heaps)
        return
    authorization = ""
    if protected_owner_oid is not None:
        owner_name, _readers = roles_fn()
        authorization = f" AUTHORIZATION {_quoted(owner_name)}"
    await session.execute(text(f"CREATE SCHEMA {_quoted(schema_name)}{authorization}"))
    await create_heaps_fn(session, spec, schema_name, create_indexes=create_indexes, ordinary_heaps=ordinary_heaps)


def _declared_owner_columns(spec: ReferenceFamilySpec, table_name: str) -> set[str]:
    """Select only columns owned by declared sequences for this exact model table."""
    owned_sequences = archive_override("_OWNED_SEQUENCES", _OWNED_SEQUENCES)
    return {
        column_name
        for _, owner_table, column_name in owned_sequences.get(spec.importer_id, ())
        if owner_table == table_name
    }


def _prepare_model_heap_table(
    model_type: Any,
    metadata: MetaData,
    spec: ReferenceFamilySpec,
    schema_name: str,
    *,
    ordinary_heaps: bool,
    physical_names: Mapping[str, str] | None,
) -> Any:
    """Clone and adjust table metadata before emitting isolated heap DDL."""
    table: Any = _clone_model_table(model_type.__table__, metadata, schema=schema_name)
    if physical_names is not None:
        table.name = physical_names[model_type.__tablename__]
    if ordinary_heaps:
        table.dialect_options["postgresql"]["partition_by"] = None
        owned_columns = _declared_owner_columns(spec, table.name)
        for column in table.columns:
            if column.identity is None and column.name not in owned_columns:
                column.autoincrement = False
    if spec.importer_id == "provider-quality" and table.primary_key.columns:
        table.primary_key.name = _index_name_for_table(table.name, f"{schema_name}_{table.name}_pkey")
    if (
        spec.importer_id in {"mrf", "mrf-address"}
        and "address_key" in table.c
        and list(table.c.keys())[-1] != "address_key"
    ):
        # Ordinary MRF stages move this column before their table swap.
        address_key_column = table.c.address_key
        table._columns.remove(address_key_column)
        table.append_column(address_key_column)
    return table


async def _create_model_heaps(
    session: Any,
    spec: ReferenceFamilySpec,
    schema_name: str,
    *,
    create_indexes: bool = True,
    ordinary_heaps: bool = False,
    physical_names: Mapping[str, str] | None = None,
) -> None:
    """Create trusted model heaps within the caller's already authenticated namespace."""
    if spec.importer_id == "mrf" and STAGE_TABLE not in spec.table_names:
        await session.execute(
            text(
                f"CREATE TABLE {_quoted(schema_name)}.{_quoted(STAGE_TABLE)} "
                f"(address_key uuid {'PRIMARY KEY' if create_indexes else 'NOT NULL'}, payload jsonb NOT NULL)"
            )
        )
    metadata = MetaData(schema=schema_name)
    for model_type in spec.model_types:
        table = _prepare_model_heap_table(
            model_type, metadata, spec, schema_name, ordinary_heaps=ordinary_heaps, physical_names=physical_names
        )
        explicit_sequences: list[tuple[str, str]] = []
        owned_sequences = archive_override("_OWNED_SEQUENCES", _OWNED_SEQUENCES)
        for sequence_name, owner_table, column_name in owned_sequences.get(spec.importer_id, ()):
            if owner_table == table.name and isinstance(table.c[column_name].default, Sequence):
                sequence = Sequence(sequence_name, schema=schema_name, data_type=table.c[column_name].type)
                await session.execute(CreateSequence(sequence))
                table.c[column_name].server_default = DefaultClause(sequence.next_value())
                explicit_sequences.append((sequence_name, column_name))
        if not create_indexes:
            _defer_table_constraints(table)
        statement = str(CreateTable(table).compile(dialect=postgresql.dialect()))
        await archive_override("_execute_model_statement", _execute_model_statement)(session, text(statement))
        for sequence_name, column_name in explicit_sequences:
            await session.execute(
                text(
                    f"ALTER SEQUENCE {_quoted(schema_name)}.{_quoted(sequence_name)} OWNED BY "
                    f"{_quoted(schema_name)}.{_quoted(table.name)}.{_quoted(column_name)}"
                )
            )
    if create_indexes:
        await archive_override("_create_model_indexes", _create_model_indexes)(
            session, spec, schema_name, physical_names=physical_names
        )


def _defer_table_constraints(table: Table) -> None:
    """Keep column semantics while delaying native constraints until family completion."""
    for column in table.columns:
        for constraint in tuple(column.constraints):
            column.constraints.remove(constraint)
            table.append_constraint(constraint)
    for constraint in table.constraints:
        constraint.ddl_if(callable_=lambda *_args, **_kwargs: False)


async def _validate_model_foreign_keys(session: Any, metadata: MetaData) -> None:
    """Check model relationships once on indexed isolated sets; install no foreign keys."""
    for table in metadata.tables.values():
        for constraint in sorted(table.foreign_key_constraints, key=lambda item: str(item.name or "")):
            table_schema = table.schema
            if table_schema is None:
                raise ReferenceFamilyArchiveError("staged model table schema is unavailable")
            elements = tuple(constraint.elements)
            parent = elements[0].column.table
            parent_schema = parent.schema
            if parent_schema is None:
                raise ReferenceFamilyArchiveError("staged model parent schema is unavailable")
            if constraint.match not in {None, "SIMPLE", "FULL"} or any(
                element.column.table is not parent for element in elements
            ):
                raise ReferenceFamilyArchiveError("model relationship match is unsupported")
            join = " AND ".join(
                f"p.{_quoted(element.column.name)}=c.{_quoted(element.parent.name)}" for element in elements
            )
            present = " AND ".join(f"c.{_quoted(element.parent.name)} IS NOT NULL" for element in elements)
            invalid = (
                f"({present}) AND NOT EXISTS("
                f"SELECT 1 FROM {_quoted(parent_schema)}.{_quoted(parent.name)} p WHERE {join})"
            )
            if constraint.match == "FULL":
                any_present = " OR ".join(f"c.{_quoted(element.parent.name)} IS NOT NULL" for element in elements)
                invalid = f"(({any_present}) AND NOT({present})) OR ({invalid})"
            violates = await session.scalar(
                text(f"SELECT EXISTS(SELECT 1 FROM {_quoted(table_schema)}.{_quoted(table.name)} c WHERE {invalid})")
            )
            if violates is not False:
                raise ReferenceFamilyArchiveError("staged model relationship differs")


async def complete_reference_family_restore(
    session: Any, ownership: ReferenceFamilyStageOwnership, *, max_bytes: int | None = None
) -> None:
    """Build reviewed model indexes after data restore, before freezing the owned stage."""
    complete_stage_fn = archive_override("complete_model_family_stage", complete_model_family_stage)
    ownership_spec_fn = archive_override("_ownership_spec", _ownership_spec)
    prepare_dict_fn = archive_override("prepare_reference_dictionary_effects", prepare_reference_dictionary_effects)

    _require_transaction(session)
    if not isinstance(ownership, ReferenceFamilyStageOwnership):
        raise ReferenceFamilyArchiveError("reference family stage ownership is invalid")
    await complete_stage_fn(session, ownership_spec_fn(ownership), ownership)
    if ownership.importer_id == "drug-claims":
        await prepare_dict_fn(session, ownership, max_bytes=max_bytes)


async def _execute_model_statement(session: Any, statement: Any) -> Any:
    """Compile the same trusted model DDL for a session or its native driver."""
    if callable(getattr(session, "is_in_transaction", None)):
        if not session.is_in_transaction():
            raise ReferenceFamilyArchiveError("model DDL requires a caller transaction")
        return await session.execute(str(statement.compile(dialect=postgresql.dialect())))
    return await session.execute(statement)


def ndc_model_family_spec() -> ReferenceFamilySpec:
    """Resolve the exact source-bound product/package model and indexed set edge."""
    ndc_module = importlib.import_module("drug_snapshot_runtime.ndc")
    return ReferenceFamilySpec(
        "ndc",
        (ndc_module.Product, ndc_module.Package),
        relationships=ndc_module.RELATIONSHIPS,
    )


async def precreate_ndc_model_heaps(
    connection: Any,
    schema_name: str,
    physical_names: Mapping[str, str],
) -> None:
    """Use model DDL for the existing operation-owned NDC pair, without indexes."""
    ndc_spec_fn = archive_override("ndc_model_family_spec", ndc_model_family_spec)
    require_targets_fn = archive_override("_require_ndc_model_targets", _require_ndc_model_targets)
    create_heaps_fn = archive_override("_create_model_heaps", _create_model_heaps)

    spec = ndc_spec_fn()
    await require_targets_fn(connection, spec, schema_name, physical_names)
    await create_heaps_fn(
        connection, spec, schema_name, create_indexes=False, ordinary_heaps=True, physical_names=physical_names
    )


async def complete_ndc_model_heaps(
    connection: Any,
    schema_name: str,
    physical_names: Mapping[str, str],
    relation_oids: Mapping[str, int],
) -> None:
    """Finish the exact NDC OIDs with the shared model index/set-check compiler."""
    ndc_spec_fn = archive_override("ndc_model_family_spec", ndc_model_family_spec)
    require_targets_fn = archive_override("_require_ndc_model_targets", _require_ndc_model_targets)
    create_indexes_fn = archive_override("_create_model_indexes", _create_model_indexes)

    spec = ndc_spec_fn()
    await require_targets_fn(connection, spec, schema_name, physical_names)
    if (
        not isinstance(relation_oids, Mapping)
        or set(relation_oids) != set(spec.table_names)
        or any(type(oid) is not int or oid <= 0 for oid in relation_oids.values())
    ):
        raise ReferenceFamilyArchiveError("NDC model heap custody differs")
    for table_name in spec.table_names:
        physical = f"{_quoted(schema_name)}.{_quoted(physical_names[table_name])}"
        await connection.execute(f"LOCK TABLE ONLY {physical} IN SHARE MODE NOWAIT")
        if await connection.fetchval("SELECT pg_catalog.to_regclass($1)::oid", physical) != relation_oids[table_name]:
            raise ReferenceFamilyArchiveError("NDC model heap custody differs")
    await create_indexes_fn(connection, spec, schema_name, create_constraints=True, physical_names=physical_names)


async def _require_ndc_model_targets(
    connection: Any,
    spec: ReferenceFamilySpec,
    schema_name: str,
    physical_names: Mapping[str, str],
) -> None:
    """Admit only the existing closed operation table names on a native transaction."""
    copy_driver_fn = archive_override("_native_model_copy_driver", _native_model_copy_driver)
    await copy_driver_fn(connection, ("execute", "fetchval"))
    _schema_name(schema_name)
    if not isinstance(physical_names, Mapping) or set(physical_names) != set(spec.table_names):
        raise ReferenceFamilyArchiveError("NDC model heap targets differ")
    identities: set[tuple[bool, str | Any]] = set()
    for table in spec.table_names:
        name = physical_names[table]
        match = (
            re.fullmatch(r"hp_ndc_a_([0-9a-f]{32})_" + table + r"|hp_ndc_" + table + r"_s_([0-9a-f]{32})", name)
            if isinstance(name, str)
            else None
        )
        if match is None:
            raise ReferenceFamilyArchiveError("NDC model heap targets differ")
        identities.add((match[1] is not None, match[1] or match[2]))
    if len(identities) != 1:
        raise ReferenceFamilyArchiveError("NDC model heap targets differ")
