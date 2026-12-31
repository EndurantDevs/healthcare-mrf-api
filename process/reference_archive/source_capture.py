# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Source pinning, generation capture, native COPY transport, and frozen TIGER projections."""

from __future__ import annotations

import asyncio
import math
import re
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import replace
from tempfile import TemporaryFile
from typing import Any

from sqlalchemy import text
from sqlalchemy.dialects import postgresql
from sqlalchemy.sql.elements import TextClause

from process.cms_doctors_immutable import capture_doctors_serving_generation, doctors_capture_contract
from process.ext.address_canon import archive_table_name
from process.geo_source_archive import create_model_family_export_clone
from process.mrf_address_publication import (
    STAGE_TABLE,
    canonical_reference_filter,
    require_native_read_catalog,
    validate_canonical_closure,
)
from process.mrf_publication_receipt import require_completed_publication
from process.native_copy_cleanup import cleanup_interrupted_copy, native_model_copy_driver
from process.reference_family_dictionary import (
    TERMINAL_CAPABILITIES,
    _source_model_name,
    _source_model_predicate,
    validate_prescription_dictionary_closure,
)
from process.reference_family_model_indexes import _create_model_indexes
from process.reference_family_result_generation import (
    capture_reference_family_serving_generation,
    read_reference_family_result_generation_authority,
)
from process.reference_family_source_capture_contract import _validate_source_capture_contract

from .catalog_utils import (
    _bounded_capture,
    _family_manifest,
    _has_source_generation_authority,
    _lock_source_family,
    _quoted,
    _require_transaction,
    _schema_digest,
    _schema_name,
    _source_metadata,
    _table_receipt,
)
from .compat import archive_attr, archive_override
from .manifests import _manifest_family_spec
from .models import (
    _IDENTIFIER,
    _SNAPSHOT,
    CAPTURED_TIGER_CONTRACT,
    CAPTURED_TIGER_SNAPSHOT_CONTRACT,
    GUARDED_SOURCE_CAPTURE_CONTRACT,
    IMMUTABLE_NUCC_SOURCE_CAPTURE_CONTRACT,
    TERMINAL_CAPTURE_CONTRACT,
    TERMINAL_CAPTURE_IMPORTERS,
    ReferenceFamilyArchiveError,
    ReferenceFamilyManifest,
    ReferenceFamilySourceCapture,
    ReferenceFamilySourceCopy,
    ReferenceFamilySpec,
    reference_family_spec,
)


async def capture_reference_family_source(
    session: Any,
    *,
    importer_id: str,
    schema_name: str,
    source_metadata: Mapping[str, Any],
    dependencies: Mapping[str, str] | None = None,
) -> ReferenceFamilySourceCapture:
    """Pin and describe one exact live family under the caller transaction."""
    spec_fn = archive_override("reference_family_spec", reference_family_spec)
    capture_fn = archive_override("_capture_reference_family_source", _capture_reference_family_source)
    _require_transaction(session)
    spec_fn(importer_id)
    _schema_name(schema_name)
    _source_metadata(source_metadata)
    await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"))
    return await capture_fn(
        session,
        importer_id=importer_id,
        schema_name=schema_name,
        source_metadata=source_metadata,
        dependencies=dependencies,
    )


async def _capture_reference_family_source(
    session: Any,
    *,
    importer_id: str,
    schema_name: str,
    source_metadata: Mapping[str, Any],
    dependencies: Mapping[str, str] | None = None,
    source_capture_contract: str | None = None,
    native_auxiliary: bool = False,
) -> ReferenceFamilySourceCapture:
    """Capture under the caller's established isolation and source fences."""
    spec_fn = archive_override("reference_family_spec", reference_family_spec)
    lock_source_fn = archive_override("_lock_source_family", _lock_source_family)
    bounded_capture_fn = archive_override("_bounded_capture", _bounded_capture)
    family_manifest_fn = archive_override("_family_manifest", _family_manifest)
    _require_transaction(session)
    spec = spec_fn(importer_id, canonical=True) if importer_id == "mrf" and native_auxiliary else spec_fn(importer_id)
    schema = _schema_name(schema_name)
    _source_metadata(source_metadata)
    if importer_id == "mrf" and STAGE_TABLE in spec.table_names:
        await lock_source_fn(session, spec, schema)
        await _require_canonical_source_catalog(session, spec, schema)
    async with bounded_capture_fn(session, lock_before_snapshot=spec.importer_id == "facility-anchors"):
        await lock_source_fn(session, spec, schema)
        publication: Mapping[str, Any] | None = None
        if importer_id == "mrf":
            publication = await require_completed_publication(session, schema, native_set=native_auxiliary)
        if spec.importer_id == "cms-doctors":
            source_capture_contract = await doctors_capture_contract(session, schema, source_capture_contract)
        if spec.importer_id == "geo":
            from process.geo_source_storage import require_geo_storage

            await require_geo_storage(session, schema_name=schema, is_incumbent=True)
            if source_capture_contract not in (None, IMMUTABLE_NUCC_SOURCE_CAPTURE_CONTRACT):
                raise ReferenceFamilyArchiveError("Geo capture requires immutable native storage")
            source_capture_contract = IMMUTABLE_NUCC_SOURCE_CAPTURE_CONTRACT
        source_serving_generation = await _capture_source_generation(
            session, spec, schema, source_metadata, source_capture_contract
        )
        if spec.importer_id in TERMINAL_CAPTURE_IMPORTERS:
            publication = source_metadata
        manifest = await family_manifest_fn(
            session,
            spec=spec,
            schema_name=schema,
            source_metadata=source_metadata,
            dependencies=dependencies,
            publication=publication,
            source_serving_generation=source_serving_generation,
        )
        if source_serving_generation is not None and spec.importer_id != "label":
            manifest = replace(
                manifest, source_capture_contract=source_capture_contract or GUARDED_SOURCE_CAPTURE_CONTRACT
            )
        snapshot = (await session.execute(text("SELECT pg_export_snapshot()"))).scalar_one()
        if not isinstance(snapshot, str) or _SNAPSHOT.fullmatch(snapshot) is None:
            raise ReferenceFamilyArchiveError("reference family source snapshot is invalid")
    return ReferenceFamilySourceCapture(manifest, schema, snapshot)


async def _require_canonical_source_catalog(session: Any, spec: ReferenceFamilySpec, schema: str) -> None:
    """Attest every locked native SOURCE relation before deriving its model rows."""
    from process.mrf_address_publication import require_canonical_source_model
    from process.mrf_address_publication import require_native_read_catalog as default_read_catalog

    relation_oid_fn = archive_attr("_relation_oid")
    read_catalog_fn = archive_override("require_native_read_catalog", default_read_catalog)
    await read_catalog_fn(
        session,
        tuple([await relation_oid_fn(session, schema, name) for name in spec.table_names if name != STAGE_TABLE]),
    )
    await require_canonical_source_model(session, schema, lambda s, n: f"{_quoted(s)}.{_quoted(n)}")


async def capture_terminal_reference_source(
    session: Any,
    *,
    importer_id: str,
    schema_name: str,
    run_id: object,
) -> dict[str, Any]:
    """Observe current locked heaps and authentic terminal evidence, not a producer generation."""
    _require_transaction(session)
    if importer_id not in TERMINAL_CAPTURE_IMPORTERS or not isinstance(run_id, str) or not run_id:
        raise ReferenceFamilyArchiveError("terminal reference source selector is invalid")
    schema = _schema_name(schema_name)
    spec = archive_override("reference_family_spec", reference_family_spec)(importer_id)
    capability = TERMINAL_CAPABILITIES[importer_id]
    await archive_override("_lock_source_family", _lock_source_family)(session, spec, schema)
    relation_oid_fn = archive_attr("_relation_oid")
    await archive_override("require_native_read_catalog", require_native_read_catalog)(
        session,
        tuple(
            [
                await relation_oid_fn(session, schema, name)
                for name in (*tuple(_source_model_name(model) for model in spec.model_types), "import_run")
            ]
        ),
    )
    terminal = (
        (
            await session.execute(
                text(
                    f"SELECT run_id,status,phase_detail,created_at::text AS created_at,"
                    f"started_at::text AS started_at,finished_at::text AS finished_at,metrics "
                    f"FROM {_quoted(schema)}.import_run WHERE importer=ANY(CAST(:importers AS text[])) "
                    "ORDER BY created_at DESC NULLS FIRST,run_id DESC LIMIT 1"
                ),
                {"importers": list(capability.importers)},
            )
        )
        .mappings()
        .one_or_none()
    )
    if (
        terminal is None
        or terminal["run_id"] != run_id
        or terminal["status"] != "succeeded"
        or terminal["phase_detail"] != capability.phase
        or any(terminal[key] is None for key in ("created_at", "started_at", "finished_at"))
        or not isinstance(terminal["metrics"], Mapping)
        or terminal["metrics"].get("schema") != schema
        or not isinstance(terminal["metrics"].get("stage_suffix"), str)
        or not terminal["metrics"]["stage_suffix"]
    ):
        raise ReferenceFamilyArchiveError("terminal reference source evidence is unavailable or superseded")
    return {
        "contract": TERMINAL_CAPTURE_CONTRACT,
        "observed_run_id": run_id,
        **{key: terminal[key] for key in ("created_at", "started_at", "finished_at")},
        "stage_suffix": terminal["metrics"]["stage_suffix"],
    }


async def _capture_source_generation(
    session: Any,
    spec: ReferenceFamilySpec,
    schema: str,
    source_metadata: Mapping[str, Any],
    source_capture_contract: str | None,
) -> Any:
    """Keep captured and ordinary generation admission meanings unchanged."""
    read_authority_fn = archive_override(
        "read_reference_family_result_generation_authority", read_reference_family_result_generation_authority
    )
    capture_terminal_fn = archive_override("capture_terminal_reference_source", capture_terminal_reference_source)
    source_gen_fn = archive_override("_source_serving_generation", _source_serving_generation)
    if source_capture_contract == IMMUTABLE_NUCC_SOURCE_CAPTURE_CONTRACT and spec.importer_id == "cms-doctors":
        return await capture_doctors_serving_generation(session, schema)
    if source_capture_contract == IMMUTABLE_NUCC_SOURCE_CAPTURE_CONTRACT and spec.importer_id == "geo":
        from process.geo_source_storage import capture_geo_generation

        return await capture_geo_generation(session, schema)
    if source_capture_contract == IMMUTABLE_NUCC_SOURCE_CAPTURE_CONTRACT:
        if spec.importer_id != "nucc":
            raise ReferenceFamilyArchiveError("immutable capture requires the NUCC family")
        from process.reference_family_result_generation import require_immutable_nucc_storage

        authority = await read_authority_fn(session, importer_id="nucc", schema_name=schema, lock=False)
        storage = await require_immutable_nucc_storage(session, schema_name=schema)
        relation = storage["child"] if "child" in storage else (schema, "nucc_taxonomy")
        if authority.serving_generation is None or authority.relations != (relation,):
            raise ReferenceFamilyArchiveError("immutable NUCC generation is unavailable or its selected child changed")
        return authority.serving_generation
    if spec.importer_id in TERMINAL_CAPTURE_IMPORTERS:
        if source_capture_contract is not None or not isinstance(source_metadata, Mapping):
            raise ReferenceFamilyArchiveError("terminal reference capture authority differs")
        expected = await capture_terminal_fn(
            session, importer_id=spec.importer_id, schema_name=schema, run_id=source_metadata.get("observed_run_id")
        )
        if dict(source_metadata) != expected:
            raise ReferenceFamilyArchiveError("terminal reference capture authority differs")
        return None
    if source_capture_contract is not None:
        if source_capture_contract != CAPTURED_TIGER_CONTRACT or spec.importer_id != "tiger" or schema != "tiger":
            raise ReferenceFamilyArchiveError("reference family capture contract is unsupported")
        from process.tiger_captured_epoch import validate_captured_origin

        validate_captured_origin(source_metadata)
        return None
    generation = await source_gen_fn(session, spec, schema)
    if spec.importer_id == "facility-anchors":
        from process.facility_address_contribution_merge import validate_observations

        if generation is None:
            raise ReferenceFamilyArchiveError("facility source generation is unavailable")
        await validate_observations(session, stage_schema=schema, schema=schema, bind_alias=False)
    return generation


async def _source_serving_generation(session: Any, spec: ReferenceFamilySpec, schema: str) -> Any:
    """Keep legacy exports generationless and reject untracked claimed origins."""
    has_authority_fn = archive_override("_has_source_generation_authority", _has_source_generation_authority)
    read_authority_fn = archive_override(
        "read_reference_family_result_generation_authority", read_reference_family_result_generation_authority
    )
    capture_gen_fn = archive_override(
        "capture_reference_family_serving_generation", capture_reference_family_serving_generation
    )
    if spec.importer_id in TERMINAL_CAPTURE_IMPORTERS:
        return None
    if not await has_authority_fn(session, spec, schema):
        return None
    authority = await read_authority_fn(session, importer_id=spec.importer_id, schema_name=schema)
    if authority.serving_generation is None:
        if spec.importer_id == "label" or authority.relations is not None:
            raise ReferenceFamilyArchiveError("reference family source generation is incomplete")
        return None
    try:
        return await capture_gen_fn(session, importer_id=spec.importer_id, schema_name=schema)
    except RuntimeError as error:
        raise ReferenceFamilyArchiveError("reference family source generation is unavailable or drifted") from error


def _require_native_source_copy(source_copy: object, on_precreated: object) -> None:
    """Historical readers remain supported; new clones require explicit protected COPY custody."""
    if not isinstance(source_copy, ReferenceFamilySourceCopy) or not callable(on_precreated):
        raise ReferenceFamilyArchiveError("reference family protected source COPY capability is unavailable")


async def _clone_source(
    session: Any,
    capture: ReferenceFamilySourceCapture,
    stage_schema: str,
    *,
    source_copy: ReferenceFamilySourceCopy | None = None,
    deadline: float | None = None,
    on_precreated: Callable[..., Awaitable[None]] | None = None,
    authorize_creation: Callable[..., Awaitable[None]] | None = None,
) -> None:
    """Precreate the complete empty family before loading its pinned source snapshot."""
    _require_native_source_copy(source_copy, on_precreated)
    assert isinstance(source_copy, ReferenceFamilySourceCopy)
    assert on_precreated is not None
    _require_frozen_source_capture(capture)
    if deadline is None or type(deadline) not in (int, float) or not math.isfinite(deadline):
        raise ReferenceFamilyArchiveError("reference family source COPY deadline is unavailable")
    if deadline <= archive_override("asyncio", asyncio).get_running_loop().time():
        raise TimeoutError("reference family source COPY deadline expired")
    if _SNAPSHOT.fullmatch(capture.postgres_snapshot) is None:
        raise ReferenceFamilyArchiveError("reference family source snapshot is invalid")
    if capture.manifest.importer_id == "nucc":
        raise ReferenceFamilyArchiveError("NUCC protected source requires dedicated preparation")
    await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"))
    await session.execute(text(f"SET TRANSACTION SNAPSHOT '{capture.postgres_snapshot}'"))
    if authorize_creation is not None:
        await authorize_creation(session)
    manifest_spec_fn = archive_override("_manifest_family_spec", _manifest_family_spec)
    export_clone_fn = archive_override("create_model_family_export_clone", create_model_family_export_clone)
    create_indexes_fn = archive_override("_create_model_indexes", _create_model_indexes)
    rebase_sequences_fn = archive_attr("_rebase_owned_sequences")
    validate_clone_sets_fn = archive_override("_validate_source_clone_sets", _validate_source_clone_sets)
    copy_tables_fn = archive_override("_copy_source_tables", _copy_source_tables)
    spec = manifest_spec_fn(capture.manifest.as_dict())
    if spec.importer_id == "mrf" and STAGE_TABLE not in spec.table_names:
        raise ReferenceFamilyArchiveError("new MRF source requires the canonical model contract")
    ownership = await export_clone_fn(session, spec, stage_schema)
    await on_precreated(session, ownership)
    await copy_tables_fn(session, capture, stage_schema, spec, source_copy, deadline)
    await create_indexes_fn(session, spec, stage_schema, create_constraints=True)
    await rebase_sequences_fn(session, stage_schema, spec.importer_id)
    await validate_clone_sets_fn(session, capture, stage_schema)


async def _copy_source_tables(
    session: Any,
    capture: ReferenceFamilySourceCapture,
    stage_schema: str,
    spec: ReferenceFamilySpec,
    source_copy: ReferenceFamilySourceCopy,
    deadline: float,
) -> None:
    """Debit one raw byte budget for the complete family and optional canonical projection."""
    copy_projection_fn = archive_override("_copy_source_projection", _copy_source_projection)
    archive_name_fn = archive_override("archive_table_name", archive_table_name)
    frozen_query_fn = archive_override("_frozen_source_query", _frozen_source_query)
    models_by_table = {model.__tablename__: model for model in spec.model_types}
    remaining_bytes = source_copy.max_bytes
    for table in capture.manifest.tables:
        source_ref = (
            f"{_quoted(capture.schema_name)}."
            f"{_quoted(archive_name_fn() if table.table_name == STAGE_TABLE else _source_model_name(models_by_table[table.table_name]))}"
        )
        column_names = tuple(column.name for column in models_by_table[table.table_name].__table__.columns)
        columns = ", ".join(_quoted(name) for name in column_names)
        predicate = (
            canonical_reference_filter(
                spec.importer_id, capture.schema_name, lambda schema, name: f"{_quoted(schema)}.{_quoted(name)}"
            )
            if table.table_name == STAGE_TABLE
            else _source_model_predicate(models_by_table[table.table_name], capture.schema_name)
        )
        query = (
            frozen_query_fn(capture.frozen_source_projection, models_by_table[table.table_name])
            if capture.frozen_source_projection is not None
            else f"SELECT {columns} FROM {source_ref} canonical {predicate}"
        )
        remaining_bytes = await copy_projection_fn(
            session, source_copy, query, stage_schema, table.table_name, column_names, remaining_bytes, deadline
        )


async def _copy_source_projection(
    session: Any,
    source_copy: ReferenceFamilySourceCopy,
    query: str | TextClause,
    schema_name: str,
    table_name: str,
    columns: tuple[str, ...],
    remaining: int,
    deadline: float,
) -> int:
    timeout = deadline - archive_override("asyncio", asyncio).get_running_loop().time()
    if timeout <= 0:
        raise TimeoutError("reference family source COPY deadline expired")
    query_args: tuple[Any, ...] = ()
    if isinstance(query, TextClause):
        compiled = query.compile(dialect=postgresql.asyncpg.dialect())
        query_args = tuple(compiled.params[name] for name in (compiled.positiontup or ()))
        query = str(compiled)
    copied = await source_copy.copy_rows(
        session,
        query,
        *query_args,
        schema_name=schema_name,
        table_name=table_name,
        columns=columns,
        max_bytes=remaining,
        timeout=timeout,
    )
    if type(copied) is not int or not 0 <= copied <= remaining:
        raise ReferenceFamilyArchiveError("reference family source COPY accounting is invalid")
    return remaining - copied


async def native_copy_projection(
    session: Any,
    query: str,
    *args: Any,
    schema_name: str,
    table_name: str,
    columns: list[str] | tuple[str, ...],
    max_bytes: int,
    timeout: float,
) -> int:
    """Copy OUT/IN sequentially on the owning transaction within one bounded spool."""
    identifier_re = archive_override("_IDENTIFIER", _IDENTIFIER)
    driver_fn = archive_override("_native_model_copy_driver", _native_model_copy_driver)
    if (
        (type(max_bytes) is not int or not 0 <= max_bytes < 2**63)
        or (type(timeout) not in (int, float) or not math.isfinite(timeout) or not 0 < timeout <= 86400)
        or (not isinstance(query, str) or not query.startswith("SELECT "))
        or (not isinstance(columns, (list, tuple)) or not 1 <= len(columns) <= 1600)
        or any(
            not isinstance(name, str) or not identifier_re.fullmatch(name)
            for name in (schema_name, table_name, *columns)
        )
        or len(set(columns)) != len(columns)
    ):
        raise ReferenceFamilyArchiveError("native model projection COPY bounds differ")
    driver = await driver_fn(session, ("copy_from_query", "copy_to_table"))
    return await archive_override("_copy_native_projection", _copy_native_projection)(
        (session, driver), query, schema_name, table_name, columns, max_bytes, timeout, *args
    )


async def _native_model_copy_driver(session: Any, methods: tuple[str, ...]) -> Any:
    """Require the caller's actual driver transaction before any native protocol command."""
    return await archive_override("native_model_copy_driver", native_model_copy_driver)(
        session, methods, _require_transaction, ReferenceFamilyArchiveError
    )


async def _capture_native_projection(
    driver: Any,
    query: str,
    spool: Any,
    max_bytes: int,
    deadline: float,
    *query_args: Any,
    copy_format: str = "binary",
) -> tuple[Any, int]:
    """Drain native COPY OUT with a fixed spool cap before restoring any payload."""
    if copy_format not in {"binary", "text"}:
        raise ReferenceFamilyArchiveError("native model projection COPY format differs")
    accounting_by_field: dict[str, Any] = {"copied_bytes": 0, "error": None}

    async def consume(chunk: bytes) -> None:
        """Bound native wire bytes, without interpreting or validating records."""
        if accounting_by_field["error"] is not None:
            return
        if accounting_by_field["copied_bytes"] + len(chunk) > max_bytes:
            accounting_by_field["error"] = ReferenceFamilyArchiveError("native model projection COPY byte cap exceeded")
            return
        try:
            spool.write(chunk)
        except Exception as error:
            accounting_by_field["error"] = error
            return
        accounting_by_field["copied_bytes"] += len(chunk)

    status = await driver.copy_from_query(
        query,
        *query_args,
        output=consume,
        format=copy_format,
        timeout=deadline - archive_override("asyncio", asyncio).get_running_loop().time(),
    )
    if accounting_by_field["error"] is not None:
        raise accounting_by_field["error"]
    return status, int(accounting_by_field["copied_bytes"])


async def _copy_native_projection(
    transport: tuple[Any, Any],
    query: str,
    schema_name: str,
    table_name: str,
    columns: list[str] | tuple[str, ...],
    max_bytes: int,
    timeout: float,
    *query_args: Any,
) -> int:
    """Keep sequential COPY OUT/IN inside one native deadline and caller-owned transaction."""
    temp_file_fn = archive_override("TemporaryFile", TemporaryFile)
    copy_owner, driver = transport
    with temp_file_fn(mode="w+b") as spool:
        try:
            async with asyncio.timeout(timeout) as deadline:
                deadline_when = deadline.when()
                if deadline_when is None:
                    raise ReferenceFamilyArchiveError("native model projection COPY deadline unavailable")
                captured, copied_bytes = await archive_override(
                    "_capture_native_projection", _capture_native_projection
                )(driver, query, spool, max_bytes, deadline_when, *query_args)
                spool.seek(0)
                restored = await driver.copy_to_table(
                    table_name,
                    schema_name=schema_name,
                    columns=tuple(columns),
                    source=spool,
                    format="binary",
                    timeout=deadline_when - archive_override("asyncio", asyncio).get_running_loop().time(),
                )
                if not isinstance(captured, str) or not re.fullmatch(r"COPY [0-9]+", captured) or captured != restored:
                    raise ReferenceFamilyArchiveError("native model projection COPY count differs")
        except (asyncio.CancelledError, TimeoutError) as interruption:
            await archive_override("cleanup_interrupted_copy", cleanup_interrupted_copy)(
                copy_owner, driver, interruption
            )
            raise
    return copied_bytes


def _validate_native_copy_batch_scope(
    model_type: Any,
    schema_name: str,
    table_name: str,
    columns: list[str] | tuple[str, ...],
    batch_rows: list[Any] | tuple[Any, ...],
    timeout: float,
) -> None:
    if (
        tuple(columns) != tuple(column.name for column in model_type.__table__.columns)
        or not isinstance(batch_rows, (list, tuple))
        or not 0 < len(batch_rows) <= 5000
        or type(timeout) not in (int, float)
        or not math.isfinite(timeout)
        or not 0 < timeout <= 300
        or any(
            not isinstance(identifier, str) or not archive_override("_IDENTIFIER", _IDENTIFIER).fullmatch(identifier)
            for identifier in (schema_name, table_name)
        )
    ):
        raise ReferenceFamilyArchiveError("native model acquisition COPY scope differs")


async def native_copy_record_batch(
    session: Any,
    model_type: Any,
    *,
    schema_name: str,
    table_name: str,
    columns: list[str] | tuple[str, ...],
    records: list[Any] | tuple[Any, ...],
    timeout: float = 300,
) -> int:
    """Append one fixed-size model batch without INSERT fallback or row hooks."""
    _require_transaction(session)
    _validate_native_copy_batch_scope(model_type, schema_name, table_name, columns, records, timeout)
    driver = await archive_override("_native_model_copy_driver", _native_model_copy_driver)(
        session, ("copy_records_to_table",)
    )
    try:
        async with asyncio.timeout(timeout):
            copied = await driver.copy_records_to_table(
                table_name, schema_name=schema_name, columns=tuple(columns), records=records, timeout=timeout
            )
    except asyncio.CancelledError, TimeoutError:
        driver.terminate()
        raise
    if copied != f"COPY {len(records)}":
        raise ReferenceFamilyArchiveError("native model acquisition COPY count differs")
    return len(records)


async def _copy_model_run_scope(
    session: Any,
    spec: ReferenceFamilySpec,
    *,
    source_schema: str,
    target_schema: str,
    target_names: list[str] | tuple[str, ...],
    run_scope: Any,
    source_copy: ReferenceFamilySourceCopy,
    deadline: float,
) -> int:
    """COPY a closed model/run projection under one family's byte cap and deadline."""
    identifier_re = archive_override("_IDENTIFIER", _IDENTIFIER)
    copy_projection_fn = archive_override("_copy_source_projection", _copy_source_projection)
    if not isinstance(run_scope, (list, tuple)) or len(run_scope) != 2:
        raise ReferenceFamilyArchiveError("source COPY model/run scope is invalid")
    run_columns, run_ids = run_scope
    if (
        not isinstance(spec, ReferenceFamilySpec)
        or not isinstance(source_copy, ReferenceFamilySourceCopy)
        or not spec.model_types
        or not isinstance(run_ids, (list, tuple))
        or not 0 < len(run_ids) <= 64
        or any(not isinstance(run, str) or re.fullmatch(r"[0-9a-f]{32}|[0-9a-f]{64}", run) is None for run in run_ids)
        or len(set(run_ids)) != len(run_ids)
        or not isinstance(target_names, (list, tuple))
        or len(target_names) != len(spec.model_types)
    ):
        raise ReferenceFamilyArchiveError("source COPY model/run scope is invalid")
    if (
        not isinstance(run_columns, (list, tuple))
        or len(run_columns) != len(spec.model_types)
        or any(
            not isinstance(column, str) or column not in model.__table__.c
            for model, column in zip(spec.model_types, run_columns, strict=True)
        )
    ):
        raise ReferenceFamilyArchiveError("source COPY run column differs from the model")
    for name in (source_schema, target_schema, *target_names, *spec.table_names):
        if not isinstance(name, str) or identifier_re.fullmatch(name) is None:
            raise ReferenceFamilyArchiveError("source COPY model identifier is invalid")
    if len(set(target_names)) != len(target_names):
        raise ReferenceFamilyArchiveError("source COPY model/run scope is invalid")
    if type(deadline) not in (int, float) or not math.isfinite(deadline):
        raise ReferenceFamilyArchiveError("source COPY deadline is unavailable")
    run_literals = ",".join("'" + run + "'" for run in run_ids)
    remaining = source_copy.max_bytes
    for model, destination_name, column in zip(spec.model_types, target_names, run_columns, strict=True):
        columns = tuple(field.name for field in model.__table__.columns)
        query = (
            "SELECT "
            + ", ".join(_quoted(field) for field in columns)
            + f" FROM {_quoted(source_schema)}.{_quoted(model.__tablename__)}"
            + f" WHERE {_quoted(column)}=ANY(ARRAY[{run_literals}]::text[])"
        )
        remaining = await copy_projection_fn(
            session, source_copy, query, target_schema, destination_name, columns, remaining, deadline
        )
    return remaining


async def _validate_source_clone_sets(session: Any, capture: ReferenceFamilySourceCapture, stage_schema: str) -> None:
    """Compare every indexed model and the exact canonical projection in the pinned snapshot."""
    manifest_spec_fn = archive_override("_manifest_family_spec", _manifest_family_spec)
    is_equal_fn = archive_attr("_is_model_table_equal")
    validate_closure_fn = archive_override("validate_canonical_closure", validate_canonical_closure)
    spec = manifest_spec_fn(capture.manifest.as_dict())
    if capture.frozen_source_projection is not None:
        await _validate_frozen_source_clone(session, capture, stage_schema, spec)
        return
    for model in spec.model_types:
        if not await is_equal_fn(
            session,
            model,
            left_schema=capture.schema_name,
            left_name=(
                archive_override("archive_table_name", archive_table_name)()
                if model.__tablename__ == STAGE_TABLE
                else _source_model_name(model)
            ),
            right_schema=stage_schema,
            right_name=model.__tablename__,
            left_predicate=(
                canonical_reference_filter(
                    spec.importer_id, capture.schema_name, lambda schema, name: f"{_quoted(schema)}.{_quoted(name)}"
                )
                if model.__tablename__ == STAGE_TABLE
                else _source_model_predicate(model, capture.schema_name) or None
            ),
        ):
            raise ReferenceFamilyArchiveError("reference family source clone differs from its pinned source")
    if spec.importer_id == "mrf" and STAGE_TABLE in spec.table_names:
        await validate_closure_fn(
            session,
            spec.importer_id,
            stage_schema,
            lambda schema, name: f"{_quoted(schema)}.{_quoted(name)}",
            address_coverage=(capture.manifest.auxiliary or {}).get("address_coverage"),
        )
    if spec.importer_id == "drug-claims":
        await validate_prescription_dictionary_closure(session, stage_schema)


def _frozen_source_query(projection: Any, model: Any) -> str:
    """Render only a finite ordered TIGER projection of qualified names."""
    if (
        type(projection) is not tuple
        or len(projection) != 2
        or any(type(pair) is not tuple or len(pair) != 2 or type(pair[1]) is not tuple for pair in projection)
        or tuple(pair[0] for pair in projection) != ("zip_state", "zcta5")
    ):
        raise ReferenceFamilyArchiveError("frozen TIGER projection is invalid")
    statements: list[str] = []
    names: set[tuple[str, str]] = set()
    columns = ", ".join(_quoted(column.name) for column in model.__table__.columns)
    for logical_table, relations in projection:
        if not 1 <= len(relations) <= 4096:
            raise ReferenceFamilyArchiveError("frozen TIGER projection is empty or unbounded")
        for relation in relations:
            if (
                type(relation) is not tuple
                or len(relation) != 2
                or any(type(part) is not str for part in relation)
                or relation in names
            ):
                raise ReferenceFamilyArchiveError("frozen TIGER qualified name is invalid")
            schema, table = relation
            qualified = _quoted(schema) + "." + _quoted(table)
            names.add(relation)
            if logical_table == model.__tablename__:
                statements.append(f"SELECT {columns} FROM ONLY {qualified}")
        if tuple(sorted(relations)) != relations or relations.count(("tiger", logical_table)) != 1:
            raise ReferenceFamilyArchiveError("frozen TIGER canonical root differs")
    if not statements or len(names) > 4096:
        raise ReferenceFamilyArchiveError("frozen TIGER projection is empty or unbounded")
    return " UNION ALL ".join(statements)


def _require_frozen_source_capture(capture: ReferenceFamilySourceCapture) -> None:
    """A new finite projection cannot be relabeled as a legacy captured origin."""
    spec_fn = archive_override("reference_family_spec", reference_family_spec)
    is_finite = capture.manifest.source_capture_contract == CAPTURED_TIGER_SNAPSHOT_CONTRACT
    if is_finite != (capture.frozen_source_projection is not None):
        raise ReferenceFamilyArchiveError("frozen TIGER capture contract differs")
    if is_finite:
        if capture.manifest.importer_id != "tiger" or capture.schema_name != "tiger":
            raise ReferenceFamilyArchiveError("frozen projection requires the TIGER source")
        _validate_source_capture_contract(capture.manifest.as_dict())
        for model in spec_fn("tiger").model_types:
            archive_override("_frozen_source_query", _frozen_source_query)(capture.frozen_source_projection, model)


async def _validate_frozen_source_clone(
    session: Any,
    capture: ReferenceFamilySourceCapture,
    stage_schema: str,
    spec: ReferenceFamilySpec,
) -> None:
    """Compare full model multisets against exactly the same finite COPY projection."""
    _require_frozen_source_capture(capture)
    frozen_query_fn = archive_override("_frozen_source_query", _frozen_source_query)
    for model in spec.model_types:
        source_sql = "(" + frozen_query_fn(capture.frozen_source_projection, model) + ")"
        fields = ", ".join(
            _quoted(column.name) + ("::text" if str(column.type).lower().startswith(("geometry", "geography")) else "")
            for column in model.__table__.columns
        )
        target_sql = f"{_quoted(stage_schema)}.{_quoted(model.__tablename__)}"
        is_equal = await session.scalar(
            text(
                f"SELECT NOT EXISTS((SELECT {fields} FROM {source_sql} canonical EXCEPT ALL SELECT {fields} FROM {target_sql}) "
                f"UNION ALL (SELECT {fields} FROM {target_sql} EXCEPT ALL SELECT {fields} FROM {source_sql} canonical))"
            )
        )
        if is_equal is not True:
            raise ReferenceFamilyArchiveError("reference family source clone differs from its pinned source")


async def _frozen_source_manifest(
    session: Any,
    *,
    source_metadata: Mapping[str, Any],
    frozen_source_projection: tuple[Any, ...],
) -> ReferenceFamilyManifest:
    """Count a finite TIGER model with the same ONLY projection later copied."""
    spec_fn = archive_override("reference_family_spec", reference_family_spec)
    table_receipt_fn = archive_override("_table_receipt", _table_receipt)
    spec = spec_fn("tiger")
    metadata, metadata_sha256 = _source_metadata(source_metadata)
    receipts = tuple(
        [
            await table_receipt_fn(
                session,
                importer_id="tiger",
                schema_name="tiger",
                model_type=model,
                frozen_source_projection=frozen_source_projection,
            )
            for model in spec.model_types
        ]
    )
    return ReferenceFamilyManifest(
        "tiger",
        receipts,
        metadata,
        metadata_sha256,
        _schema_digest(receipts),
        publication_authority="captured-epoch",
        source_capture_contract=CAPTURED_TIGER_SNAPSHOT_CONTRACT,
    )
