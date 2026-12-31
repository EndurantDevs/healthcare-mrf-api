# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Authenticated V4 compiler input COPY, taxonomy scope session, and graph compilation."""

from __future__ import annotations

import asyncio
import hashlib
import os
import shutil
import stat
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator, Iterable, Mapping
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from typing import Any

from api.ptg2_code_filters import INFERRED_PROVIDER_TAXONOMY_RULES
from db.connection import db
from process.ptg_parts.db_tables import _quote_ident
from process.ptg_parts.ptg2_v4_graph_compiler import (
    V4GraphCompilationResult,
    V4GraphNpiScopePreparation,
    compile_provider_graph_v4_rust,
    prepare_provider_graph_v4_npi_scope_rust,
)
from process.ptg_pipeline.publish.compat import publish_override
from process.ptg_pipeline.publish.finalizer_blocks import _mapping
from process.ptg_pipeline.publish.models import _V4CompilerCopySpec, _V4MeasuredCopyReader
from process.ptg_pipeline.publish.v4_references import _v4_compiler_artifact


def _sha256_path_from_open_file(source: Any) -> str:
    digest = hashlib.sha256()
    for chunk in iter(lambda: source.read(1024 * 1024), b""):
        digest.update(chunk)
    return digest.hexdigest()


def _validate_v4_copy_file(
    copy_file: Any,
    observed_metadata: os.stat_result,
    spec: _V4CompilerCopySpec,
    *,
    path_metadata: os.stat_result,
    phase: str,
) -> None:
    """Authenticate one open descriptor against its expected file identity."""
    copy_file.seek(0)
    sha256_loader = publish_override("_sha256_path_from_open_file", _sha256_path_from_open_file)
    observed_sha256 = sha256_loader(copy_file)
    if (
        stat.S_ISLNK(path_metadata.st_mode)
        or not stat.S_ISREG(path_metadata.st_mode)
        or observed_metadata.st_dev != path_metadata.st_dev
        or observed_metadata.st_ino != path_metadata.st_ino
        or observed_metadata.st_size != spec.expected_byte_count
        or observed_metadata.st_mtime_ns != path_metadata.st_mtime_ns
        or observed_sha256 != spec.expected_sha256
    ):
        raise RuntimeError(f"PTG V4 {spec.label} changed {phase}")


@contextmanager
def _authenticated_v4_copy_file(
    path: Path,
    spec: _V4CompilerCopySpec,
) -> Generator[tuple[Any, os.stat_result]]:
    """Open one regular compiler file without following a replaced symlink."""
    validate_copy = publish_override("_validate_v4_copy_file", _validate_v4_copy_file)
    active_os = publish_override("os", os)
    try:
        path_metadata = path.lstat()
        descriptor = active_os.open(path, active_os.O_RDONLY | active_os.O_NOFOLLOW)
    except OSError as exc:
        raise RuntimeError(f"PTG V4 {spec.label} is unavailable") from exc
    copy_file = active_os.fdopen(descriptor, "rb")
    try:
        opened_metadata = active_os.fstat(copy_file.fileno())
        validate_copy(
            copy_file,
            opened_metadata,
            spec,
            path_metadata=path_metadata,
            phase="at COPY open",
        )
        yield copy_file, opened_metadata
    finally:
        copy_file.close()


async def _copy_authenticated_v4_compiler_input(
    session: Any,
    path: Path,
    *,
    spec: _V4CompilerCopySpec,
    progress_callback: Callable[[str, int], None] | None,
) -> None:
    """Authenticate the same open descriptor before and after binary COPY."""
    open_copy_file = publish_override("_authenticated_v4_copy_file", _authenticated_v4_copy_file)
    validate_copy = publish_override("_validate_v4_copy_file", _validate_v4_copy_file)
    with open_copy_file(path, spec) as (copy_file, opened_metadata):
        copy_file.seek(0)
        connection = await session.connection()
        raw_connection = await connection.get_raw_connection()
        driver_connection = getattr(raw_connection, "driver_connection", raw_connection)
        copy_to_table = getattr(driver_connection, "copy_to_table", None)
        if copy_to_table is None:
            raise NotImplementedError("active database driver does not expose binary COPY")
        await copy_to_table(
            spec.stage_table,
            source=_V4MeasuredCopyReader(copy_file, progress_callback),
            schema_name=spec.schema_name,
            columns=list(spec.columns),
            format="binary",
        )
        validate_copy(
            copy_file,
            os.fstat(copy_file.fileno()),
            spec,
            path_metadata=opened_metadata,
            phase="during COPY",
        )


async def _close_v4_taxonomy_scope(
    session: Any,
    connection: Any,
    quoted_stage: str,
) -> None:
    """Drop one run-owned TEMP scope or invalidate its pinned connection."""
    active_db = publish_override("db", db)
    try:
        if session.in_transaction():
            await session.rollback()
        async with session.begin():
            await session.execute(active_db.text(f"DROP TABLE IF EXISTS {quoted_stage}"))
    except BaseException:
        await session.close()
        await connection.invalidate()
        raise
    await session.close()


@asynccontextmanager
async def _v4_taxonomy_scope_session(stage_table: str) -> AsyncGenerator[Any]:
    """Pin one backend across TEMP creation and the read-only source lookup."""
    active_db = publish_override("db", db)
    close_scope = publish_override("_close_v4_taxonomy_scope", _close_v4_taxonomy_scope)
    if active_db.engine is None or active_db.session_factory is None:
        await active_db.connect()
    if active_db.engine is None or active_db.session_factory is None:
        raise RuntimeError("PTG V4 taxonomy database is unavailable")
    quoted_stage = _quote_ident(stage_table)
    async with active_db.engine.connect() as connection:
        session = active_db.session_factory(bind=connection)
        try:
            async with session.begin():
                await session.execute(
                    active_db.text(
                        f"CREATE TEMP TABLE {quoted_stage} "
                        "(npi_key integer PRIMARY KEY CHECK (npi_key >= 0), "
                        " npi bigint NOT NULL UNIQUE "
                        " CHECK (npi BETWEEN 1000000000 AND 9999999999)) "
                        "ON COMMIT PRESERVE ROWS"
                    )
                )
            async with session.begin():
                await session.execute(active_db.text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
                yield session
        finally:
            cleanup_task = asyncio.create_task(close_scope(session, connection, quoted_stage))
            try:
                await asyncio.shield(cleanup_task)
            except asyncio.CancelledError:
                await cleanup_task
                raise


def _v4_taxonomy_copy_progress(
    progress_callback: Callable[[str, Mapping[str, int]], None] | None,
) -> Callable[[str, int], None] | None:
    """Adapt exact COPY byte movement to the importer progress contract."""
    if progress_callback is None:
        return None

    def report_copy_progress(name: str, count: int) -> None:
        """Forward one measured taxonomy COPY counter."""
        progress_callback("taxonomy input preparation", {str(name): int(count)})

    return report_copy_progress


def _taxonomy_input_complete(
    prepared_input: Mapping[str, Any],
    progress_callback: Callable[[str, Mapping[str, int]], None] | None,
) -> None:
    """Report the authenticated taxonomy-input boundary exactly once."""
    if progress_callback is None:
        return
    member_contract = _mapping(prepared_input.get("members"), "taxonomy member artifact")
    rule_contracts = prepared_input.get("rules")
    if not isinstance(rule_contracts, list):
        raise RuntimeError("PTG V4 taxonomy preparation rules changed")
    progress_callback(
        "taxonomy input preparation",
        {
            "completed_rows": sum(int(_mapping(rule, "taxonomy rule")["member_count"]) for rule in rule_contracts),
            "completed_bytes": int(member_contract["byte_count"]),
            "completed_batches": 1,
        },
    )


def _taxonomy_copy_complete(
    compilation: V4GraphCompilationResult,
    progress_callback: Callable[[str, Mapping[str, int]], None] | None,
) -> None:
    """Report the selected taxonomy COPY only after publication succeeds."""
    if progress_callback is None:
        return
    compiler_artifact = publish_override("_v4_compiler_artifact", _v4_compiler_artifact)
    taxonomy_artifact = compiler_artifact(compilation, "inferred_taxonomy_candidates")
    progress_callback(
        "selected taxonomy copy publication",
        {
            "published_rows": int(taxonomy_artifact.row_count),
            "published_bytes": int(taxonomy_artifact.byte_count),
            "completed_batches": 1,
        },
    )


async def _wait_for_v4_graph_compilation(
    compile_task: asyncio.Task[V4GraphCompilationResult],
    touch_build: Callable[[], Awaitable[Any]],
) -> V4GraphCompilationResult:
    """Wait for native compilation while retaining the shared-build lease."""
    active_asyncio = publish_override("asyncio", asyncio)
    while True:
        try:
            return await active_asyncio.wait_for(active_asyncio.shield(compile_task), timeout=30.0)
        except TimeoutError:
            await touch_build()


def _cleanup_v4_graph_inputs(
    input_directory: Path,
    npi_scope: V4GraphNpiScopePreparation | None,
    taxonomy_input: Mapping[str, Any] | None,
) -> None:
    """Remove every run-owned compiler input after success or failure."""
    if taxonomy_input is not None:
        Path(str(taxonomy_input["members"]["path"])).unlink(missing_ok=True)
    if npi_scope is not None:
        npi_scope.cleanup()
    shutil.rmtree(input_directory, ignore_errors=True)


async def _copy_v4_taxonomy_scope(
    session: Any,
    npi_scope: V4GraphNpiScopePreparation,
    *,
    stage_table: str,
    progress_callback: Callable[[str, int], None] | None,
) -> None:
    """COPY and validate one authenticated dense source-local NPI scope."""
    active_db = publish_override("db", db)
    copy_compiler_input = publish_override(
        "_copy_authenticated_v4_compiler_input",
        _copy_authenticated_v4_compiler_input,
    )
    scope_manifest = npi_scope.manifest
    await copy_compiler_input(
        session,
        npi_scope.copy_path,
        spec=_V4CompilerCopySpec(
            schema_name="pg_temp",
            stage_table=stage_table,
            columns=("npi_key", "npi"),
            expected_byte_count=int(scope_manifest["output_byte_count"]),
            expected_sha256=str(scope_manifest["output_sha256"]),
            label="NPI scope prepass",
        ),
        progress_callback=progress_callback,
    )
    temporary_schema = _quote_ident("pg_temp")
    quoted_stage = _quote_ident(stage_table)
    scope_result = await session.execute(
        active_db.text(
            f"SELECT COUNT(*)::bigint, "
            f"COUNT(DISTINCT npi_key)::bigint, "
            f"COUNT(DISTINCT npi)::bigint "
            f"FROM {temporary_schema}.{quoted_stage}"
        )
    )
    expected_count = int(scope_manifest["row_count"])
    if tuple(map(int, scope_result.one())) != (expected_count, expected_count, expected_count):
        raise RuntimeError("PTG V4 NPI scope stage changed before taxonomy lookup")


async def _prepare_v4_taxonomy_compiler_input(
    npi_scope: V4GraphNpiScopePreparation,
    *,
    schema_name: str,
    work_directory: Path,
    progress_callback: Callable[[str, Mapping[str, int]], None] | None,
) -> Mapping[str, Any]:
    """Resolve bounded taxonomy evidence from one immutable scope transaction."""
    from process.ptg_parts.ptg2_v4_taxonomy_candidates import (
        prepare_v4_inferred_taxonomy_compiler_input,
    )

    scope_session = publish_override("_v4_taxonomy_scope_session", _v4_taxonomy_scope_session)
    copy_scope = publish_override("_copy_v4_taxonomy_scope", _copy_v4_taxonomy_scope)
    report_complete = publish_override("_taxonomy_input_complete", _taxonomy_input_complete)
    rules = publish_override("INFERRED_PROVIDER_TAXONOMY_RULES", INFERRED_PROVIDER_TAXONOMY_RULES)

    stage_table = f"ptg2_v4_npi_scope_input_{uuid.uuid4().hex[:20]}"
    members_path = work_directory / "v4-inferred-taxonomy-members.u32le"
    members_path.unlink(missing_ok=True)
    try:
        scope_manifest = npi_scope.manifest
        async with scope_session(stage_table) as session:
            await copy_scope(
                session,
                npi_scope,
                stage_table=stage_table,
                progress_callback=_v4_taxonomy_copy_progress(progress_callback),
            )
            prepared_input = await prepare_v4_inferred_taxonomy_compiler_input(
                session,
                schema_name=schema_name,
                npi_scope_stage_table=stage_table,
                npi_scope_stage_schema_name="pg_temp",
                npi_scope_sha256=str(scope_manifest["output_sha256"]),
                rules=rules,
                members_path=members_path,
            )
            report_complete(prepared_input, progress_callback)
            return prepared_input
    except BaseException:
        members_path.unlink(missing_ok=True)
        raise


async def _compile_v4_provider_graph(
    *,
    graph_artifact_entries: Iterable[Mapping[str, Any]],
    provider_set_key_map_path: Path,
    work_directory: Path,
    schema_name: str,
    touch_build: Callable[[], Awaitable[Any]],
    progress_callback: Callable[[str, Mapping[str, int]], None] | None,
) -> V4GraphCompilationResult:
    """Prepare, compile, and always remove one adaptive V4 input bundle."""
    prepare_scope = publish_override(
        "prepare_provider_graph_v4_npi_scope_rust",
        prepare_provider_graph_v4_npi_scope_rust,
    )
    prepare_taxonomy = publish_override(
        "_prepare_v4_taxonomy_compiler_input",
        _prepare_v4_taxonomy_compiler_input,
    )
    compile_graph = publish_override("compile_provider_graph_v4_rust", compile_provider_graph_v4_rust)
    wait_for_compile = publish_override("_wait_for_v4_graph_compilation", _wait_for_v4_graph_compilation)
    cleanup_inputs = publish_override("_cleanup_v4_graph_inputs", _cleanup_v4_graph_inputs)

    input_directory = work_directory / f"provider-graph-v4-input-{uuid.uuid4().hex}"
    input_directory.mkdir(mode=0o700)
    npi_scope: V4GraphNpiScopePreparation | None = None
    taxonomy_input: Mapping[str, Any] | None = None
    compile_task: asyncio.Task[V4GraphCompilationResult] | None = None
    try:
        npi_scope = await prepare_scope(
            graph_artifact_entries=graph_artifact_entries,
            output_path=input_directory / "npi-scope.copy",
        )
        await touch_build()
        taxonomy_input = await prepare_taxonomy(
            npi_scope,
            schema_name=schema_name,
            work_directory=input_directory,
            progress_callback=progress_callback,
        )
        await touch_build()
        compile_task = asyncio.create_task(
            compile_graph(
                graph_artifact_entries=npi_scope.graph_artifact_entries,
                provider_set_key_map_path=provider_set_key_map_path,
                npi_scope=npi_scope,
                inferred_taxonomy=taxonomy_input,
                output_directory=work_directory / "provider-graph-v4-native",
            )
        )
        return await wait_for_compile(compile_task, touch_build)
    finally:
        if compile_task is not None and not compile_task.done():
            compile_task.cancel()
            await asyncio.gather(compile_task, return_exceptions=True)
        cleanup_inputs(input_directory, npi_scope, taxonomy_input)
