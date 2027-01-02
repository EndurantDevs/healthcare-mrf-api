# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Finalization, table rotation, publication transaction, and commit reconciliation for NPI."""

from __future__ import annotations

import asyncio
import datetime
import time
from collections.abc import Awaitable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any

from db.models import NPIAddress, NPIData, NPIDataOtherIdentifier, NPIDataTaxonomy, NPIPhoneStaffing
from process.importers.npi.compat import npi_facade
from process.importers.npi.constants import (
    _NPI_CONTROL_ATTEMPT_ID_KEY,
    _NPI_CONTROL_ATTEMPT_STARTED_AT_KEY,
    _NPI_CONTROL_COMMITTED_FINISHED_AT_KEY,
    _NPI_CONTROL_COMMITTED_HEARTBEAT_AT_KEY,
    _NPI_CONTROL_COMMITTED_RESULT_KEY,
    _NPI_CONTROL_TERMINAL_COMMITTED_KEY,
    _NPI_IMPORT_LEASE_KEY,
    _NPI_PRIOR_DATES_SNAPSHOT_KEY,
    _NPPES_EVIDENCE_METRICS_KEY,
    NPIPrerequisiteError,
    _archived_identifier,
    _is_environment_enabled,
    _npi_staging_model,
    _NpiImportLease,
    _postgres_identifier,
)
from process.importers.npi.enrichment import (
    _create_staged_additional_indexes,
    _enrich_npi_address_stage,
    _has_schema_column,
    _has_schema_table,
)
from process.npi_canonical_publication import NPI_CANONICAL_TABLES, NpiCanonicalPublicationInput
from process.npi_canonical_publication_store import NpiCanonicalPublicationCommit

_NPI_ADDRESS_FIELD_MAP = {
    "first_line": "first_line",
    "second_line": "second_line",
    "city": "city_name",
    "state": "state_name",
    "zip": "postal_code",
    "country": "COALESCE(NULLIF(country_code, ''), 'US')",
}


@dataclass
class _NpiFinalizeState:
    ctx: dict[str, Any]
    context: dict[str, Any]
    import_date: str
    run_id: str
    attempt_id: str
    attempt_started_at: str
    db_schema: str
    evidence_receipt: Any
    evidence_metrics: dict[str, object]
    phase_timings: list[dict[str, object]] = field(default_factory=list)
    postgis_availability: dict[str, bool | None] = field(default_factory=lambda: {"available": None})


@dataclass(frozen=True)
class _NpiPublicationSeal:
    stage_table_by_live_table: dict[str, str]
    stage_row_counts_by_table: dict[str, int]
    publication_row_counts: tuple[int, ...]
    terminal_progress_by_name: dict[str, object]


def _required_npi_control_attempt(context: dict[str, Any], run_id: str) -> tuple[str, str]:
    """Return the exact wrapper attempt authorized to publish live tables."""
    attempt_id = str(context.get(_NPI_CONTROL_ATTEMPT_ID_KEY) or "").strip()
    attempt_started_at = str(context.get(_NPI_CONTROL_ATTEMPT_STARTED_AT_KEY) or "").strip()
    if not run_id or not attempt_id or not attempt_started_at or not attempt_id.startswith(run_id + ":"):
        raise NPIPrerequisiteError("NPI control attempt identity is missing")
    return attempt_id, attempt_started_at


def _canonical_publication_import_date(import_date: str) -> str:
    """Convert the staging suffix to the receipt's canonical date."""
    try:
        return datetime.datetime.strptime(import_date, "%Y%m%d").date().isoformat()
    except TypeError, ValueError:
        raise NPIPrerequisiteError("NPI import date is invalid") from None


def _canonical_publication_row_counts(counts_by_table: dict[str, int]) -> tuple[int, ...]:
    """Order the exact six live-table censuses for the receipt contract."""
    try:
        counts = tuple(counts_by_table[table] for table in NPI_CANONICAL_TABLES)
    except KeyError, TypeError:
        raise NPIPrerequisiteError("NPI staging census is incomplete") from None
    if any(type(count) is not int or count < 0 for count in counts):
        raise NPIPrerequisiteError("NPI staging census is invalid")
    return counts


async def _install_npi_postseal_guards(
    connection: Any,
    *,
    schema: str,
    stage_tables: tuple[str, ...],
) -> None:
    """Carry the transaction-local post-seal write fence into the new live tables."""
    guard_function = f"{schema}.guard_npi_canonical_publication_after_seal"
    for stage_table in stage_tables:
        fixed_stage = _postgres_identifier(stage_table)
        qualified_stage = f"{schema}.{fixed_stage}"
        await connection.execute(
            "DROP TRIGGER IF EXISTS "
            "npi_canonical_publication_postseal_write_guard "
            f"ON {qualified_stage}; "
            "CREATE TRIGGER npi_canonical_publication_postseal_write_guard "
            f"BEFORE INSERT OR UPDATE OR DELETE ON {qualified_stage} "
            f"FOR EACH STATEMENT EXECUTE FUNCTION {guard_function}(); "
            f"ALTER TABLE {qualified_stage} ENABLE ALWAYS TRIGGER "
            "npi_canonical_publication_postseal_write_guard; "
            "DROP TRIGGER IF EXISTS "
            "npi_canonical_publication_postseal_truncate_guard "
            f"ON {qualified_stage}; "
            "CREATE TRIGGER npi_canonical_publication_postseal_truncate_guard "
            f"BEFORE TRUNCATE ON {qualified_stage} FOR EACH STATEMENT "
            f"EXECUTE FUNCTION {guard_function}(); "
            f"ALTER TABLE {qualified_stage} ENABLE ALWAYS TRIGGER "
            "npi_canonical_publication_postseal_truncate_guard;"
        )


async def _archive_npi_index(
    connection: Any,
    *,
    schema: str,
    index_name: str,
) -> None:
    """Move one live index aside on the publication transaction."""
    fixed_schema = _postgres_identifier(schema)
    fixed_index = _postgres_identifier(index_name)
    archived_name = _postgres_identifier(_archived_identifier(fixed_index))
    await connection.execute(f"DROP INDEX IF EXISTS {fixed_schema}.{archived_name};")
    await connection.execute(f"ALTER INDEX IF EXISTS {fixed_schema}.{fixed_index} RENAME TO {archived_name};")


async def _lock_npi_publication_relations(
    connection: Any,
    *,
    schema: str,
    stage_table_by_live_table: dict[str, str],
) -> None:
    """Prelock every affected relation before rotation, preserving initial publication."""
    names = sorted(
        {
            _postgres_identifier(name)
            for live, stage in stage_table_by_live_table.items()
            for name in (live, live + "_old", stage)
        }
    )
    existing_names = await connection.fetch(
        "SELECT name FROM unnest($2::text[]) AS relations(name) "
        "WHERE to_regclass(format('%I.%I',$1::text,name)) IS NOT NULL ORDER BY name",
        schema,
        names,
    )
    installed_names = tuple(entry["name"] for entry in existing_names)
    if not set(stage_table_by_live_table.values()).issubset(installed_names):
        raise NPIPrerequisiteError("NPI staging table disappeared before publication")
    private_names = tuple(name for name in installed_names if name not in stage_table_by_live_table)
    fixed_schema = _postgres_identifier(schema)
    await connection.execute(
        "LOCK TABLE "
        + ", ".join(f"{fixed_schema}.{name}" for name in private_names)
        + " IN ACCESS EXCLUSIVE MODE NOWAIT"
    )
    await npi_facade().lock_live_serving_relations(
        connection.execute,
        fixed_schema,
        set(installed_names).intersection(stage_table_by_live_table),
    )


async def _rotate_npi_canonical_table(
    connection: Any,
    *,
    schema: str,
    live_table: str,
    stage_table: str,
    index_suffixes: tuple[str, ...],
) -> None:
    """Atomically promote one staged NPI relation and its named indexes."""
    fixed_schema = _postgres_identifier(schema)
    fixed_live = _postgres_identifier(live_table)
    fixed_stage = _postgres_identifier(stage_table)
    from process.native_publication_read_access import preserve_publication_reads

    await preserve_publication_reads(connection, schema=fixed_schema, live_table=fixed_live, stage_table=fixed_stage)
    await connection.execute(f"DROP TABLE IF EXISTS {fixed_schema}.{fixed_live}_old;")
    await connection.execute(f"ALTER TABLE IF EXISTS {fixed_schema}.{fixed_live} RENAME TO {fixed_live}_old;")
    await connection.execute(f"ALTER TABLE {fixed_schema}.{fixed_stage} RENAME TO {fixed_live};")
    await _archive_npi_index(connection, schema=fixed_schema, index_name=f"{fixed_live}_idx_primary")
    await connection.execute(
        f"ALTER INDEX IF EXISTS {fixed_schema}.{fixed_stage}_idx_primary RENAME TO {fixed_live}_idx_primary;"
    )
    for index_suffix in index_suffixes:
        fixed_suffix = _postgres_identifier(index_suffix)
        await _archive_npi_index(connection, schema=fixed_schema, index_name=f"{fixed_live}_idx_{fixed_suffix}")
        await connection.execute(
            f"ALTER INDEX IF EXISTS {fixed_schema}.{fixed_stage}_idx_{fixed_suffix} "
            f"RENAME TO {fixed_live}_idx_{fixed_suffix};"
        )


def _npi_shutdown_timing(
    phase: str,
    status: str,
    started: float,
    started_at: str,
) -> tuple[dict[str, object], float]:
    """Shape one terminal NPI shutdown timing record."""
    elapsed = round(time.monotonic() - started, 3)
    return (
        {
            "phase": phase,
            "status": status,
            "elapsed_seconds": elapsed,
            "started_at": started_at,
            "finished_at": datetime.datetime.now(datetime.UTC).isoformat(),
        },
        elapsed,
    )


def _emit_npi_shutdown_progress(run_id: str, phase: str, status: str, done: int) -> None:
    """Emit one shutdown phase transition when control is attached."""
    if not run_id:
        return
    action = "completed" if done else ("failed" if status == "failed" else "started")
    npi_facade().enqueue_live_progress(
        run_id=run_id,
        importer="npi",
        status=status,
        phase=f"npi shutdown {phase}",
        unit="phase",
        total=1,
        done=done,
        pct=100 if done else 0,
        message=f"npi shutdown {phase} {action}",
    )


async def _load_npi_commit_on_fresh_connection(
    *,
    schema: str,
    commit: NpiCanonicalPublicationCommit,
    progress_by_name: dict[str, object],
    metrics_by_name: dict[str, object],
    attempt: tuple[str, str, str] | None = None,
) -> NpiCanonicalPublicationCommit | None:
    """Read one exact commit without reusing an uncertain connection."""
    facade = npi_facade()
    try:
        async with facade.db.acquire_driver() as connection:
            async with connection.transaction():
                await connection.execute("SET LOCAL lock_timeout='30s'")
                await connection.execute("SET LOCAL statement_timeout='35s'")
                commit_run_id = attempt[0] if commit.receipt is None and attempt is not None else commit.receipt.run_id
                is_settled = await facade.has_settled_npi_publication(
                    connection,
                    schema=schema,
                    run_id=commit_run_id,
                )
                if not is_settled:
                    return None
                if commit.receipt is None:
                    return await facade.load_unreceipted_npi_commit(
                        connection,
                        schema=schema,
                        attempt=attempt,
                        progress_by_name=progress_by_name,
                        metrics_by_name=metrics_by_name,
                    )
                return await facade.load_committed_npi_publication(
                    connection,
                    schema=schema,
                    receipt=commit.receipt,
                    progress_by_name=progress_by_name,
                    metrics_by_name=metrics_by_name,
                )
    except BaseException:
        return None


async def _reconcile_npi_commit_after_error(
    *,
    schema: str,
    commit: NpiCanonicalPublicationCommit,
    progress_by_name: dict[str, object],
    metrics_by_name: dict[str, object],
    attempt: tuple[str, str, str] | None = None,
) -> NpiCanonicalPublicationCommit | None:
    """Shield one fresh read while the publishing task may be canceled."""
    reconcile_task = asyncio.create_task(
        _load_npi_commit_on_fresh_connection(
            schema=schema,
            commit=commit,
            progress_by_name=progress_by_name,
            metrics_by_name=metrics_by_name,
            attempt=attempt,
        )
    )
    while True:
        try:
            return await asyncio.shield(reconcile_task)
        except asyncio.CancelledError:
            continue


def _install_npi_committed_control_state(
    context: dict[str, Any],
    publication_state_by_name: dict[str, Any],
) -> None:
    """Expose one exact durable terminal projection to the control wrapper."""
    publication_commit = publication_state_by_name.get("commit")
    terminal_progress_by_name = publication_state_by_name.get("progress")
    terminal_metrics_by_name = publication_state_by_name.get("metrics")
    if (
        type(publication_commit) is not NpiCanonicalPublicationCommit
        or type(terminal_progress_by_name) is not dict
        or type(terminal_metrics_by_name) is not dict
    ):
        raise NPIPrerequisiteError("NPI publication commit is invalid")
    context["preserve_control_run_finished_at"] = True
    context[_NPI_CONTROL_COMMITTED_HEARTBEAT_AT_KEY] = publication_commit.heartbeat_at
    context[_NPI_CONTROL_COMMITTED_FINISHED_AT_KEY] = publication_commit.finished_at
    context[_NPI_CONTROL_COMMITTED_RESULT_KEY] = {
        **terminal_metrics_by_name,
        "terminal_progress": terminal_progress_by_name,
    }
    context[_NPI_CONTROL_TERMINAL_COMMITTED_KEY] = True


@asynccontextmanager
async def _npi_publication_transaction(
    *,
    lease: _NpiImportLease,
    schema: str,
    context: dict[str, Any],
    publication_state_by_name: dict[str, Any],
):
    """Converge an uncertain transaction exit onto its durable receipt seal."""
    facade = npi_facade()
    try:
        async with lease.connection.transaction():
            yield
    except BaseException as transaction_error:
        commit = publication_state_by_name.get("commit")
        progress_by_name = publication_state_by_name.get("progress")
        metrics_by_name = publication_state_by_name.get("metrics")
        if (
            type(commit) is not NpiCanonicalPublicationCommit
            or type(progress_by_name) is not dict
            or type(metrics_by_name) is not dict
        ):
            raise
        raw_attempt = publication_state_by_name.get("attempt")
        attempt = raw_attempt if isinstance(raw_attempt, tuple) else None
        reconciled = await facade._reconcile_npi_commit_after_error(
            schema=schema,
            commit=commit,
            progress_by_name=progress_by_name,
            metrics_by_name=metrics_by_name,
            attempt=attempt,
        )
        if reconciled is None:
            if isinstance(transaction_error, asyncio.CancelledError):
                raise
            raise facade.publication_error() from None
        publication_state_by_name["commit"] = reconciled
        current_task = asyncio.current_task()
        while current_task is not None and current_task.cancelling():
            current_task.uncancel()
    _install_npi_committed_control_state(context, publication_state_by_name)


def _print_time_info_best_effort(started_at: object) -> None:
    """Report elapsed import time without invalidating an already-committed run."""
    try:
        npi_facade().print_time_info(started_at)
    except Exception as timing_error:
        print(f"Warning: failed to report NPI import timing: {type(timing_error).__name__}")


async def _run_timed_shutdown_phase(
    state: _NpiFinalizeState,
    phase: str,
    awaitable: Awaitable[Any],
) -> Any:
    started = time.monotonic()
    started_at = datetime.datetime.now(datetime.UTC).isoformat()
    print(f"NPI_SHUTDOWN_PHASE_START phase={phase} started_at={started_at}")
    _emit_npi_shutdown_progress(state.run_id, phase, "running", 0)
    try:
        phase_outcome = await awaitable
    except Exception:
        timing, elapsed = _npi_shutdown_timing(phase, "failed", started, started_at)
        state.phase_timings.append(timing)
        print(f"NPI_SHUTDOWN_PHASE_FAILED phase={phase} elapsed_seconds={elapsed}")
        _emit_npi_shutdown_progress(state.run_id, phase, "failed", 0)
        raise
    timing, elapsed = _npi_shutdown_timing(phase, "succeeded", started, started_at)
    state.phase_timings.append(timing)
    print(f"NPI_SHUTDOWN_PHASE_DONE phase={phase} elapsed_seconds={elapsed}")
    _emit_npi_shutdown_progress(state.run_id, phase, "running", 1)
    return phase_outcome


async def _has_postgis_support(state: _NpiFinalizeState) -> bool:
    if state.postgis_availability["available"] is None:
        facade = npi_facade()
        geography_type = await facade.db.scalar("SELECT to_regtype('geography');")
        st_makepoint = await facade.db.scalar(
            "SELECT to_regprocedure('st_makepoint(double precision, double precision)');"
        )
        state.postgis_availability["available"] = bool(geography_type and st_makepoint)
        if not state.postgis_availability["available"]:
            print("PostGIS is unavailable; geo GIST index creation will be skipped.")
    return bool(state.postgis_availability["available"])


async def _prepare_finalize_state(ctx: dict[str, Any]) -> _NpiFinalizeState | None:
    facade = npi_facade()
    import_date = ctx["import_date"]
    context = ctx.get("context") or {}
    if not context.get("run"):
        print("No NPI jobs ran in this worker session; skipping shutdown validation.")
        return None
    run_id = str(context.get("control_run_id") or ctx.get("control_run_id") or "").strip()
    attempt_id, attempt_started_at = _required_npi_control_attempt(context, run_id)
    await facade._assert_npi_import_lease(context)
    if context.get("test_mode"):
        raise NPIPrerequisiteError("NPI test mode cannot publish live tables")
    evidence_config = facade._nppes_evidence_runtime_config(context)
    evidence_receipt = facade._required_nppes_evidence_receipt(context) if evidence_config.required else None
    evidence_metrics: dict[str, object] = (
        {"mode": "off"} if evidence_receipt is None else facade._nppes_evidence_metrics(evidence_receipt)
    )
    await facade.ensure_database(bool(context.get("test_mode")))
    db_schema = facade._runtime_db_schema()
    if facade._npi_requires_nucc(context):
        await facade._assert_nucc_ready(db_schema)
    if facade.source_enabled("nppes"):
        await facade._assert_nppes_canonical_ready(db_schema)
    has_missing_stage = False
    for model_class in facade._NPI_STAGING_CLASSES:
        staged_model = _npi_staging_model(model_class, import_date)
        stage_exists = await facade.db.scalar(f"SELECT to_regclass('{db_schema}.{staged_model.__tablename__}');")
        has_missing_stage = has_missing_stage or not bool(stage_exists)
    if has_missing_stage:
        raise NPIPrerequisiteError("NPI staging table set is incomplete")
    staged_address_model = _npi_staging_model(NPIAddress, import_date)
    npi_address_count = await facade.db.scalar(facade.select(facade.func.count(staged_address_model.npi)))
    if not npi_address_count or npi_address_count < 5_000_000:
        raise NPIPrerequisiteError("NPI staging address census is incomplete")
    return _NpiFinalizeState(
        ctx=ctx,
        context=context,
        import_date=import_date,
        run_id=run_id,
        attempt_id=attempt_id,
        attempt_started_at=attempt_started_at,
        db_schema=db_schema,
        evidence_receipt=evidence_receipt,
        evidence_metrics=evidence_metrics,
    )


async def _run_canonical_address_phases(
    state: _NpiFinalizeState,
    staged_address_table: str,
) -> Any:
    facade = npi_facade()
    if not facade.source_enabled("nppes"):
        return None

    async def cancel_check() -> None:
        await facade.raise_if_cancelled(state.ctx, {"run_id": state.run_id})

    address_stats = await _run_timed_shutdown_phase(
        state,
        "canonical_address_resolve",
        facade.resolve_npi_address_archive(
            staging_table=staged_address_table,
            field_map=_NPI_ADDRESS_FIELD_MAP,
            schema=state.db_schema,
            cancel_check=cancel_check,
        ),
    )
    if _is_environment_enabled("HLTHPRT_NPI_OPENADDRESSES_BACKFILL", False):
        oa_stats = await _run_timed_shutdown_phase(
            state,
            "openaddresses_archive_backfill",
            facade.refresh_archive_geocodes_from_openaddresses_sharded(
                schema=state.db_schema,
                run_id=state.run_id or None,
            ),
        )
        print(
            "OpenAddresses archive backfill after NPI canonical resolve: "
            f"exact={oa_stats.exact_updates} fuzzy={oa_stats.fuzzy_updates} "
            f"relaxed={oa_stats.relaxed_updates}"
        )
    else:
        print(
            "Skipping OpenAddresses archive backfill after NPI canonical resolve; "
            "set HLTHPRT_NPI_OPENADDRESSES_BACKFILL=1 to run it."
        )
    return address_stats


async def _run_preserve_dates_phase(state: _NpiFinalizeState, staged_address_table: str) -> None:
    facade = npi_facade()
    owned_snapshot = state.context.get(_NPI_PRIOR_DATES_SNAPSHOT_KEY)
    prior_dates_snapshot = owned_snapshot[1] if (owned_snapshot and owned_snapshot[0] == state.db_schema) else None

    async def has_table(table_name: str) -> bool:
        return await _has_schema_table(state.db_schema, table_name)

    async def has_table_column(table_name: str, column_name: str) -> bool:
        return await _has_schema_column(state.db_schema, table_name, column_name)

    await _run_timed_shutdown_phase(
        state,
        "preserve_unchanged_npi_address_dates",
        facade._preserve_staged_npi_address_dates(
            state.db_schema,
            staged_address_table,
            NPIAddress.__main_table__,
            has_table_fn=has_table,
            has_table_column_fn=has_table_column,
            extra_prior_table=prior_dates_snapshot,
        ),
    )


async def _enrich_other_identifiers_stage(
    state: _NpiFinalizeState,
    staged_models_by_table: dict[str, Any],
    staged_model: Any,
    deferred_npi_indexes_obj: Any,
) -> Any:
    facade = npi_facade()
    print("Updating NPI do_business_as arrays from other identifiers...")
    target_npi_cls = staged_models_by_table.get(NPIData.__main_table__)
    target_table_name = target_npi_cls.__tablename__ if target_npi_cls else NPIData.__tablename__
    await _run_timed_shutdown_phase(
        state,
        "do_business_as_enrichment",
        facade.refresh_do_business_as(
            target_table=target_table_name,
            source_table=staged_model.__tablename__,
            test_mode=bool(state.context.get("test_mode")),
        ),
    )
    taxonomy_stage = _npi_staging_model(NPIDataTaxonomy, state.import_date)
    await _run_timed_shutdown_phase(
        state,
        "search_taxonomy_projection",
        facade.refresh_npi_search_taxonomy_codes(
            npi_table=target_table_name,
            taxonomy_table=taxonomy_stage.__tablename__,
            schema=state.db_schema,
        ),
    )
    if deferred_npi_indexes_obj is not None:
        await _create_staged_additional_indexes(
            state.db_schema,
            NPIData,
            deferred_npi_indexes_obj,
            lambda: _has_postgis_support(state),
            lambda phase, awaitable: _run_timed_shutdown_phase(state, phase, awaitable),
        )
        return None
    return deferred_npi_indexes_obj


async def _enrich_and_index_stages(state: _NpiFinalizeState) -> dict[str, Any]:
    facade = npi_facade()
    staged_models_by_table: dict[str, Any] = {}
    deferred_npi_indexes_obj: Any = None
    timed_phase = lambda phase, awaitable: _run_timed_shutdown_phase(state, phase, awaitable)
    has_postgis_fn = lambda: _has_postgis_support(state)

    async with facade.db.transaction():
        for model_cls in facade._NPI_STAGING_CLASSES:
            staged_model = _npi_staging_model(model_cls, state.import_date)
            staged_models_by_table[model_cls.__main_table__] = staged_model
            if model_cls is NPIData:
                deferred_npi_indexes_obj = staged_model
            if model_cls is NPIDataOtherIdentifier:
                deferred_npi_indexes_obj = await _enrich_other_identifiers_stage(
                    state,
                    staged_models_by_table,
                    staged_model,
                    deferred_npi_indexes_obj,
                )
            if model_cls is NPIAddress:
                await _enrich_npi_address_stage(state.db_schema, state.import_date, staged_model, timed_phase)
            if model_cls is NPIPhoneStaffing:
                address_stage = staged_models_by_table.get(NPIAddress.__main_table__)
                if address_stage is None:
                    raise NPIPrerequisiteError("NPI address staging model is unavailable")
                await timed_phase(
                    "phone_staffing_rebuild",
                    facade.rebuild_phone_staffing_table(
                        target_table=staged_model.__tablename__,
                        address_table=address_stage.__tablename__,
                        schema=state.db_schema,
                    ),
                )
            if model_cls is not NPIData:
                await _create_staged_additional_indexes(
                    state.db_schema, model_cls, staged_model, has_postgis_fn, timed_phase
                )
        if deferred_npi_indexes_obj is not None:
            await _create_staged_additional_indexes(
                state.db_schema, NPIData, deferred_npi_indexes_obj, has_postgis_fn, timed_phase
            )
    return staged_models_by_table


async def _vacuum_staged_tables(
    state: _NpiFinalizeState,
    staged_models_by_table: dict[str, Any],
) -> None:
    facade = npi_facade()

    async def vacuum_table(staged_model: Any) -> None:
        if not await _has_schema_table(state.db_schema, staged_model.__tablename__):
            raise NPIPrerequisiteError("NPI staging table disappeared before vacuum")
        print(f"Post-Index VACUUM FULL ANALYZE {state.db_schema}.{staged_model.__tablename__};")
        await _run_timed_shutdown_phase(
            state,
            f"vacuum_analyze:{staged_model.__tablename__}",
            facade.db.execute_ddl(f"VACUUM FULL ANALYZE {state.db_schema}.{staged_model.__tablename__};"),
        )

    vacuum_tasks = [
        asyncio.create_task(vacuum_table(staged_models_by_table[model_cls.__main_table__]))
        for model_cls in facade._NPI_STAGING_CLASSES
    ]
    await facade._drain_npi_save_tasks(vacuum_tasks)


def _build_publication_seal(
    stage_table_by_live_table: dict[str, str],
    stage_row_counts_by_table: dict[str, int],
) -> _NpiPublicationSeal:
    publication_row_counts = _canonical_publication_row_counts(stage_row_counts_by_table)
    published_address_count = stage_row_counts_by_table["npi_address"]
    terminal_progress_by_name: dict[str, object] = {
        "unit": "rows",
        "done": published_address_count,
        "total": published_address_count,
        "pct": 100,
        "message": "succeeded",
        "phase": "npi published",
    }
    return _NpiPublicationSeal(
        stage_table_by_live_table=stage_table_by_live_table,
        stage_row_counts_by_table=stage_row_counts_by_table,
        publication_row_counts=publication_row_counts,
        terminal_progress_by_name=terminal_progress_by_name,
    )


async def _seal_and_count_stages(
    state: _NpiFinalizeState,
    lease: _NpiImportLease,
    schema: str,
    staged_models_by_table: dict[str, Any],
) -> _NpiPublicationSeal:
    facade = npi_facade()
    await facade.lock_npi_publication_attempt(
        lease.connection,
        schema=schema,
        run_id=state.run_id,
        attempt_id=state.attempt_id,
        attempt_started_at=state.attempt_started_at,
    )
    await facade.raise_if_cancelled(state.ctx, {"run_id": state.run_id})
    await facade._assert_npi_import_lease(state.context)

    stage_table_by_live_table = {
        _postgres_identifier(model_cls.__main_table__): _postgres_identifier(
            staged_models_by_table[model_cls.__main_table__].__tablename__
        )
        for model_cls in facade._NPI_STAGING_CLASSES
    }
    stage_tables = tuple(stage_table_by_live_table.values())
    await lease.connection.execute(
        "LOCK TABLE "
        + ", ".join(f"{schema}.{stage_table}" for stage_table in stage_tables)
        + " IN ACCESS EXCLUSIVE MODE NOWAIT"
    )
    await facade._install_npi_postseal_guards(lease.connection, schema=schema, stage_tables=stage_tables)
    await facade.install_npi_result_revision_guards(lease.connection, schema_name=schema, stage_tables=stage_tables)
    await _run_timed_shutdown_phase(
        state,
        "search_taxonomy_projection_validation",
        facade.validate_npi_search_taxonomy_projection(
            npi_table=stage_table_by_live_table["npi"],
            taxonomy_table=stage_table_by_live_table["npi_taxonomy"],
            schema=schema,
            connection=lease.connection,
        ),
    )
    stage_row_counts_by_table: dict[str, int] = {}
    for live_table, stage_table in stage_table_by_live_table.items():
        stage_row_counts_by_table[live_table] = await lease.connection.fetchval(
            f"SELECT count(*)::bigint FROM {schema}.{stage_table}"
        )
    return _build_publication_seal(stage_table_by_live_table, stage_row_counts_by_table)


async def _commit_publication_receipt(
    state: _NpiFinalizeState,
    lease: _NpiImportLease,
    schema: str,
    publication_import_date: str,
    seal: _NpiPublicationSeal,
    terminal_metrics_by_name: dict[str, object],
    publication_state_by_name: dict[str, Any],
) -> None:
    facade = npi_facade()
    publication_state_by_name["progress"] = seal.terminal_progress_by_name
    publication_state_by_name["metrics"] = terminal_metrics_by_name
    if state.evidence_receipt is None:
        attempt = (state.run_id, state.attempt_id, state.attempt_started_at)
        publication_state_by_name["attempt"] = attempt
        publication_state_by_name["commit"] = await facade.commit_unreceipted_npi_publication(
            lease.connection,
            schema=schema,
            attempt=attempt,
            progress_by_name=seal.terminal_progress_by_name,
            metrics_by_name=terminal_metrics_by_name,
        )
        return
    publication_receipt = await facade.insert_npi_publication_receipt(
        lease.connection,
        schema=schema,
        publication_input=NpiCanonicalPublicationInput(
            state.run_id,
            state.attempt_id,
            state.attempt_started_at,
            state.evidence_receipt.chain_ref,
            publication_import_date,
            await facade.canonical_relation_oids(lease.connection, schema=schema),
            seal.publication_row_counts,
        ),
    )
    await facade.publish_local_npi_result_generation(
        lease.connection,
        schema_name=schema,
        receipt=publication_receipt,
    )
    terminal_metrics_by_name["npi_canonical_publication"] = facade.npi_publication_metrics(publication_receipt)
    publication_state_by_name["commit"] = await facade.mark_npi_publication_succeeded(
        lease.connection,
        schema=schema,
        receipt=publication_receipt,
        progress_by_name=seal.terminal_progress_by_name,
        metrics_by_name=terminal_metrics_by_name,
    )


async def _rotate_and_commit_publication(
    state: _NpiFinalizeState,
    lease: _NpiImportLease,
    schema: str,
    publication_import_date: str,
    staged_models_by_table: dict[str, Any],
    terminal_metrics_by_name: dict[str, object],
    publication_state_by_name: dict[str, Any],
) -> None:
    facade = npi_facade()
    seal = await _seal_and_count_stages(state, lease, schema, staged_models_by_table)
    terminal_metrics_by_name.update(
        {
            "stage_rows": seal.stage_row_counts_by_table,
            "npi_address_rows": seal.stage_row_counts_by_table["npi_address"],
        }
    )
    await facade.raise_if_cancelled(state.ctx, {"run_id": state.run_id})
    await facade._assert_npi_import_lease(state.context)
    await facade._lock_npi_publication_relations(
        lease.connection,
        schema=schema,
        stage_table_by_live_table=seal.stage_table_by_live_table,
    )
    for model_cls in facade._NPI_STAGING_CLASSES:
        staged_model = staged_models_by_table[model_cls.__main_table__]
        live_table = _postgres_identifier(staged_model.__main_table__)
        stage_table = _postgres_identifier(staged_model.__tablename__)
        index_definitions = tuple(getattr(model_cls, "__my_initial_indexes__", ()) or ()) + tuple(
            getattr(model_cls, "__my_additional_indexes__", ()) or ()
        )
        index_suffixes = tuple(
            index_definition.get("name", "_".join(index_definition.get("index_elements")))
            for index_definition in index_definitions
        )
        await _run_timed_shutdown_phase(
            state,
            f"publish_swap:{live_table}",
            facade._rotate_npi_canonical_table(
                lease.connection,
                schema=schema,
                live_table=live_table,
                stage_table=stage_table,
                index_suffixes=index_suffixes,
            ),
        )
    await facade.mark_procedure_taxonomy_inputs_changed(schema, lease.connection.execute, "npi_taxonomy")
    await _commit_publication_receipt(
        state,
        lease,
        schema,
        publication_import_date,
        seal,
        terminal_metrics_by_name,
        publication_state_by_name,
    )


async def _publish_with_lock_retries(
    state: _NpiFinalizeState,
    staged_models_by_table: dict[str, Any],
    terminal_metrics_by_name: dict[str, object],
) -> None:
    facade = npi_facade()
    await facade.raise_if_cancelled(state.ctx, {"run_id": state.run_id})
    await facade._assert_npi_import_lease(state.context)
    lease = state.context.get(_NPI_IMPORT_LEASE_KEY)
    if type(lease) is not _NpiImportLease:
        raise NPIPrerequisiteError("NPI import lease is missing")
    schema = _postgres_identifier(state.db_schema)
    publication_import_date = _canonical_publication_import_date(state.import_date)
    for publication_attempt in range(1, 5):
        publication_state_by_name: dict[str, Any] = {}
        try:
            async with (
                facade.suppress_control_run_heartbeat_persistence(state.run_id),
                facade._npi_publication_transaction(
                    lease=lease,
                    schema=schema,
                    context=state.context,
                    publication_state_by_name=publication_state_by_name,
                ),
            ):
                await _rotate_and_commit_publication(
                    state,
                    lease,
                    schema,
                    publication_import_date,
                    staged_models_by_table,
                    terminal_metrics_by_name,
                    publication_state_by_name,
                )
            break
        except Exception as error:
            await facade.wait_for_publication_lock(error, publication_attempt)


async def run_npi_finalize_attempt(ctx: dict[str, Any]) -> dict[str, Any] | None:
    """Finalize, index, validate, and atomically publish an NPI import."""
    facade = npi_facade()
    state = await _prepare_finalize_state(ctx)
    if state is None:
        return None
    staged_address_table = _npi_staging_model(NPIAddress, state.import_date).__tablename__
    address_stats = await _run_canonical_address_phases(state, staged_address_table)
    await _run_preserve_dates_phase(state, staged_address_table)
    staged_models_by_table = await _enrich_and_index_stages(state)
    await _vacuum_staged_tables(state, staged_models_by_table)
    terminal_metrics_by_name: dict[str, object] = {
        "npi_shutdown_phase_timings": state.phase_timings,
        **({"address_resolve": address_stats.__dict__} if address_stats else {}),
        "openaddresses_backfill_enabled": _is_environment_enabled("HLTHPRT_NPI_OPENADDRESSES_BACKFILL", False),
        _NPPES_EVIDENCE_METRICS_KEY: state.evidence_metrics,
    }
    await _publish_with_lock_retries(state, staged_models_by_table, terminal_metrics_by_name)
    committed_result_by_name = state.context.get(_NPI_CONTROL_COMMITTED_RESULT_KEY)
    if type(committed_result_by_name) is not dict:
        raise NPIPrerequisiteError("NPI publication result is invalid")
    await facade._drop_owned_prior_dates_snapshot(state.context)
    await facade.provider_geo_search.refresh_after_publication("npi", test_mode=bool(state.context.get("test_mode")))
    _print_time_info_best_effort(state.context["start"])
    return committed_result_by_name
