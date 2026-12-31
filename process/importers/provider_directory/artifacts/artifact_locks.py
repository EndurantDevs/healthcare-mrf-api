# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Artifact build-lock guards, fence locks, relation inspection, and scope guards."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator, Generator, Sequence
from typing import Any

from sqlalchemy import text as sa_text

from db.models import ProviderDirectoryAPIEndpoint, ProviderDirectorySource, db
from process import provider_directory_serving_recovery as serving_recovery
from process.importers.provider_directory.artifacts.scope_layout import _provider_directory_artifact_scope_table_prefix
from process.importers.provider_directory.compat import (
    monolith_attr,
    monolith_logger,
    monolith_module,
    monolith_override,
)
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildFence,
    ProviderDirectoryArtifactBuildStale,
    ProviderDirectoryArtifactCutoverConflict,
    ProviderDirectoryArtifactDatasetFence,
    ProviderDirectoryPreparedArtifactStage,
    ProviderDirectoryPreparedProfileDelta,
)

__all__ = (
    "_acquire_provider_directory_artifact_build_lock",
    "_acquire_provider_directory_artifact_cutover_lock",
    "_acquire_provider_directory_artifact_target_lock",
    "_assert_provider_directory_artifact_build_fence",
    "_assert_provider_directory_logged_relation",
    "_discover_provider_directory_artifact_scope_tables",
    "_is_provider_directory_artifact_cutover_retryable",
    "_lock_artifact_fence_aliases",
    "_lock_artifact_fence_endpoint_advisories",
    "_lock_artifact_fence_endpoints",
    "_lock_provider_directory_artifact_tables",
    "_lock_source_publication_controls",
    "_prepare_provider_directory_artifact_stage",
    "_provider_directory_artifact_build_guard",
    "_provider_directory_artifact_relation_scope",
    "_provider_directory_artifact_scope_guard",
    "_provider_directory_artifact_transaction_timeout_seconds",
    "_provider_directory_relation_attribute",
    "_provider_directory_relation_oid",
    "_reap_provider_directory_artifact_scope_tables",
    "_release_provider_directory_artifact_build_lock",
    "_tighten_provider_directory_artifact_cutover_timeout",
    "_try_provider_directory_artifact_build_lock",
)


def _override(default: Any) -> Any:
    return monolith_override(default.__name__, default)


@contextlib.contextmanager
def _provider_directory_artifact_relation_scope(
    relation_overrides: dict[str, str | tuple[str, str]],
) -> Generator[None]:
    """Temporarily route artifact dependencies to prepared stage relations."""
    merged_overrides_by_relation = dict(monolith_attr("_PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES").get())
    merged_overrides_by_relation.update(relation_overrides)
    relation_token = monolith_attr("_PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES").set(merged_overrides_by_relation)
    try:
        yield
    finally:
        monolith_attr("_PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES").reset(relation_token)


async def _try_provider_directory_artifact_build_lock(engine: Any, build_lock_key: str) -> Any | None:
    """Acquire one session advisory lock attempt on a dedicated connection."""

    connection = await engine.connect()
    try:
        lock_result = await connection.execute(
            monolith_override("sa_text", sa_text)("SELECT pg_try_advisory_lock(hashtextextended(:build_lock_key, 0));"),
            {"build_lock_key": build_lock_key},
        )
        acquired = bool(lock_result.scalar())
        await connection.commit()
    except Exception:
        await connection.close()
        raise
    if acquired:
        return connection
    await connection.close()
    return None


async def _acquire_provider_directory_artifact_build_lock(engine: Any, build_lock_key: str) -> Any | None:
    """Retry bounded acquisition of the artifact build guard."""

    for attempt_index in range(monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_BUILD_LOCK_ATTEMPTS")):
        connection = await _override(_try_provider_directory_artifact_build_lock)(engine, build_lock_key)
        if connection is not None:
            return connection
        if attempt_index + 1 < monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_BUILD_LOCK_ATTEMPTS"):
            await monolith_override("asyncio", asyncio).sleep(
                monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_BUILD_LOCK_BACKOFF_SECONDS") * (attempt_index + 1)
            )
    return None


async def _release_provider_directory_artifact_build_lock(
    connection: Any, build_lock_key: str, *, maintenance_admission: Any = None
) -> None:
    """Release and close the dedicated artifact build-lock connection."""

    outcome = (
        maintenance_admission.wal_tracker.owned_control_maintenance_outcome
        if maintenance_admission is not None
        else None
    )
    if (
        outcome is not None
        and outcome.connection is connection
        and not outcome.cleanup_complete
        or getattr(connection, "closed", False)
        or getattr(connection, "invalidated", False)
    ):
        return
    try:
        unlock_result = await connection.execute(
            monolith_override("sa_text", sa_text)("SELECT pg_advisory_unlock(hashtextextended(:build_lock_key, 0));"),
            {"build_lock_key": build_lock_key},
        )
        unlocked = bool(unlock_result.scalar())
        await connection.commit()
        if not unlocked:
            monolith_logger().error("Provider Directory artifact build lock was lost: %s", build_lock_key)
    except Exception:
        monolith_logger().exception("Failed to release Provider Directory artifact build lock: %s", build_lock_key)
        with monolith_override("contextlib", contextlib).suppress(Exception):
            await connection.invalidate()
    finally:
        await connection.close()


@contextlib.asynccontextmanager
async def _provider_directory_artifact_build_guard(
    schema: str,
    target_relation: str,
) -> AsyncGenerator[ProviderDirectoryArtifactBuildFence]:
    """Serialize staged builds with an independently owned advisory connection."""

    if monolith_override("db", db).engine is None:
        await monolith_override("db", db).connect()
    assert monolith_override("db", db).engine is not None
    build_lock_key = f"provider-directory-artifact-build:{schema}.{target_relation}"
    connection = await _override(_acquire_provider_directory_artifact_build_lock)(
        monolith_override("db", db).engine, build_lock_key
    )
    if connection is None:
        raise _override(ProviderDirectoryArtifactCutoverConflict)(target_relation)
    maintenance_admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    try:
        from process.provider_directory_cms_preparation import active_nonprofile_sql_transaction

        async with active_nonprofile_sql_transaction(monolith_module()):
            from process.provider_directory_artifact_bundle_preparation import artifact_publication

            publication = (
                (False, None)
                if target_relation == "provider_directory_artifact_scope"
                else await artifact_publication(monolith_module(), schema, target_relation)
            )
        from process.provider_directory_profile_control_maintenance import control_maintenance_fence

        maintenance = (
            control_maintenance_fence(monolith_module(), connection)
            if target_relation == "provider_directory_artifact_scope"
            else monolith_override("contextlib", contextlib).nullcontext()
        )
        async with maintenance:
            yield _override(ProviderDirectoryArtifactBuildFence)((schema, target_relation), publication)
    finally:
        await _override(_release_provider_directory_artifact_build_lock)(
            connection, build_lock_key, maintenance_admission=maintenance_admission
        )


async def _provider_directory_relation_oid(schema: str, relation: str) -> int | None:
    """Return the PostgreSQL relation identity used to fence stale builds."""

    relation_oid = await monolith_override("db", db).scalar(
        """
        SELECT cls.oid::bigint
          FROM pg_class cls
          JOIN pg_namespace ns ON ns.oid = cls.relnamespace
         WHERE ns.nspname = :schema_name
           AND cls.relname = :relation_name;
        """,
        schema_name=schema,
        relation_name=relation,
    )
    return int(relation_oid) if relation_oid is not None else None


async def _provider_directory_relation_attribute(
    schema: str,
    relation: str,
    attribute: str,
) -> str | None:
    if attribute not in {"relkind", "relpersistence"}:
        raise ValueError(f"unsupported PostgreSQL relation attribute: {attribute}")
    value = await monolith_override("db", db).scalar(
        f"""
        SELECT cls.{attribute}::text
          FROM pg_class cls
          JOIN pg_namespace ns ON ns.oid = cls.relnamespace
         WHERE ns.nspname = :schema_name
           AND cls.relname = :relation_name;
        """,
        schema_name=schema,
        relation_name=relation,
    )
    return str(value) if value is not None else None


async def _assert_provider_directory_logged_relation(schema: str, relation: str) -> None:
    from process import provider_directory_address_overlay_stage_ops as overlay_stage_ops

    persistence = await _override(_provider_directory_relation_attribute)(schema, relation, "relpersistence")
    if persistence != "p":
        raise RuntimeError(f"Provider Directory artifact relation {schema}.{relation} is not LOGGED: {persistence!r}")
    await overlay_stage_ops.assert_partitioned_relation_logged(monolith_module(), schema, relation)


def _is_provider_directory_artifact_cutover_retryable(exc: Exception) -> bool:
    if isinstance(exc, _override(ProviderDirectoryArtifactCutoverConflict)):
        return True
    error_values = (exc, getattr(exc, "orig", None), getattr(exc, "__cause__", None))
    return any(
        getattr(error, "pgcode", None) == "55P03" or getattr(error, "sqlstate", None) == "55P03"
        for error in error_values
        if error is not None
    )


async def _lock_provider_directory_artifact_tables(
    schema: str,
    relations: tuple[str, ...],
    *,
    read_only: bool = False,
) -> None:
    for relation in relations:
        relkind = await _override(_provider_directory_relation_attribute)(schema, relation, "relkind")
        if relkind in {"r", "p"}:
            mode = "ACCESS SHARE" if read_only else "ACCESS EXCLUSIVE"
            only_prefix = "ONLY " if relkind == "p" else ""
            await monolith_override("db", db).status(
                f"LOCK TABLE {only_prefix}{monolith_attr('_qt')(schema, relation)} IN {mode} MODE NOWAIT;"
            )


async def _prepare_provider_directory_artifact_stage(schema: str, stage_table: str) -> None:
    from process import provider_directory_address_overlay_cutover as overlay_cutover
    from process.provider_directory_artifact_bundle_preparation import freeze_artifact_stage
    from process.provider_directory_cms_preparation import active_nonprofile_sql_transaction, check_stage_logging

    await check_stage_logging(monolith_module(), schema, stage_table)
    async with active_nonprofile_sql_transaction(monolith_module()):
        await overlay_cutover.set_stage_logged_for_kind(monolith_module(), schema, stage_table)
        await _override(_assert_provider_directory_logged_relation)(schema, stage_table)
        await freeze_artifact_stage(monolith_module(), schema, stage_table)


async def _acquire_provider_directory_artifact_cutover_lock(
    stage: ProviderDirectoryPreparedArtifactStage,
) -> None:
    await _override(_acquire_provider_directory_artifact_target_lock)(
        stage.schema,
        stage.target_relation,
    )


async def _acquire_provider_directory_artifact_target_lock(
    schema: str,
    target_relation: str,
) -> None:
    """Acquire one deterministic transaction-scoped artifact lock."""

    acquired = await monolith_override("db", db).scalar(
        "SELECT pg_try_advisory_xact_lock(hashtextextended(:target_lock_key, 0));",
        target_lock_key=(f"provider-directory-artifact-cutover:{schema}.{target_relation}"),
    )
    if not acquired:
        raise _override(ProviderDirectoryArtifactCutoverConflict)(target_relation)


async def _assert_provider_directory_artifact_build_fence(stage: ProviderDirectoryPreparedArtifactStage) -> None:
    from process.provider_directory_artifact_bundle_preparation import assert_artifact_build_fence

    await assert_artifact_build_fence(monolith_module(), stage)


def _provider_directory_artifact_transaction_timeout_seconds(
    dataset_fence: ProviderDirectoryArtifactDatasetFence | None,
    *,
    profile_delta: ProviderDirectoryPreparedProfileDelta | None = None,
    stages: Sequence[ProviderDirectoryPreparedArtifactStage] = (),
) -> float:
    """Return the outer wall for one exact publication transaction."""
    if profile_delta is not None:
        return monolith_attr("PROVIDER_DIRECTORY_PROFILE_DELTA_PROMOTION_TIMEOUT_SECONDS")
    if dataset_fence is not None and dataset_fence.should_select_validated_candidates:
        return monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_CANDIDATE_TRANSACTION_TIMEOUT_SECONDS")
    from process import provider_directory_address_overlay_cutover as overlay_cutover

    base = monolith_override("serving_recovery", serving_recovery).preparation_timeout(
        monolith_module(), monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_TRANSACTION_TIMEOUT_SECONDS")
    )
    return overlay_cutover.partition_swap_cutover_timeout_seconds(stages, base)


def _tighten_provider_directory_artifact_cutover_timeout(
    cutover_timeout: asyncio.Timeout | None,
    dataset_fence: ProviderDirectoryArtifactDatasetFence | None = None,
    *,
    stages: Sequence[ProviderDirectoryPreparedArtifactStage] = (),
) -> None:
    """Restore the short wall unless a validated candidate must publish."""
    if cutover_timeout is None or dataset_fence is not None and dataset_fence.should_select_validated_candidates:
        return
    from process import provider_directory_address_overlay_cutover as overlay_cutover

    overlay_cutover.reschedule_cutover_timeout(
        cutover_timeout, stages, monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_TRANSACTION_TIMEOUT_SECONDS")
    )


async def _lock_source_publication_controls() -> None:
    """Hold metadata names while the cut takes its endpoint, alias and dataset row fences."""
    from process.provider_directory_generic_source_policy import require_source_publication_transaction

    publisher = await require_source_publication_transaction(monolith_override("db", db))
    if publisher.policy.schema != monolith_attr("_schema")():
        raise RuntimeError("provider_directory_source_publication_schema_changed")
    endpoint_ref = monolith_attr("_unscoped_qt")(
        monolith_attr("_schema")(), _override(ProviderDirectoryAPIEndpoint).__tablename__
    )
    source_ref = monolith_attr("_unscoped_qt")(
        monolith_attr("_schema")(), _override(ProviderDirectorySource).__tablename__
    )
    await monolith_override("db", db).status(f"LOCK TABLE {endpoint_ref} IN ACCESS SHARE MODE NOWAIT;")
    await monolith_override("db", db).status(f"LOCK TABLE {source_ref} IN ACCESS SHARE MODE NOWAIT;")


async def _lock_artifact_fence_endpoint_advisories(
    fence: ProviderDirectoryArtifactDatasetFence,
    executor: Any,
) -> None:
    """Serialize each endpoint before taking source or dataset row locks."""

    for endpoint_id in fence.endpoint_ids:
        await executor.status(
            "SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended(:endpoint_id, 0));",
            endpoint_id=endpoint_id,
        )


async def _lock_artifact_fence_endpoints(
    fence: ProviderDirectoryArtifactDatasetFence,
    executor: Any,
) -> None:
    """Serialize cutover with endpoint dataset promotion."""
    endpoint_ref = monolith_attr("_unscoped_qt")(
        monolith_attr("_schema")(),
        _override(ProviderDirectoryAPIEndpoint).__tablename__,
    )
    endpoint_rows = await executor.all(
        f"""
        SELECT endpoint_id
          FROM {endpoint_ref}
         WHERE endpoint_id = ANY(CAST(:endpoint_ids AS varchar[]))
         ORDER BY endpoint_id
         FOR UPDATE;
        """,
        endpoint_ids=fence.endpoint_ids,
    )
    locked_endpoint_ids = sorted(
        endpoint_id
        for endpoint_row in endpoint_rows
        if (
            endpoint_id := monolith_attr("_clean_text")(
                monolith_attr("_pagination_checkpoint_row_mapping")(endpoint_row).get("endpoint_id")
            )
        )
    )
    if locked_endpoint_ids != fence.endpoint_ids:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_api_endpoint_changed")


async def _lock_artifact_fence_aliases(
    fence: ProviderDirectoryArtifactDatasetFence,
    executor: Any,
) -> list[Any]:
    """Lock and return the source aliases explicitly selected by the fence."""
    source_ref = monolith_attr("_unscoped_qt")(
        monolith_attr("_schema")(), _override(ProviderDirectorySource).__tablename__
    )
    return await executor.all(
        f"""
        SELECT source.source_id,
               source.endpoint_id,
               to_jsonb(source) AS source_record_json
          FROM {source_ref} AS source
         WHERE source.source_id = ANY(CAST(:source_ids AS varchar[]))
         ORDER BY source.source_id, source.endpoint_id
         FOR SHARE OF source;
        """,
        source_ids=fence.locked_source_ids,
    )


async def _discover_provider_directory_artifact_scope_tables(
    schema: str,
) -> list[str]:
    """Return prior scratch tables without mutating admitted state."""

    prefixes = tuple(
        sorted(
            {
                _override(_provider_directory_artifact_scope_table_prefix)(model.__tablename__) + "_"
                for model in (_override(ProviderDirectorySource), *monolith_attr("RESOURCE_MODELS"))
            }
        )
    )
    table_rows = await monolith_override("db", db).all(
        """
        SELECT tablename
          FROM pg_tables
         WHERE schemaname = :schema_name
           AND tablename LIKE ANY(CAST(:scope_patterns AS text[]))
         ORDER BY tablename;
        """,
        schema_name=schema,
        scope_patterns=[f"{prefix}%" for prefix in prefixes],
    )
    table_names = sorted(
        table_name
        for table_row in table_rows
        if (
            table_name := monolith_attr("_clean_text")(
                monolith_attr("_pagination_checkpoint_row_mapping")(table_row).get("tablename")
            )
        )
        and any(table_name.startswith(prefix) for prefix in prefixes)
    )
    return table_names


async def _reap_provider_directory_artifact_scope_tables(schema: str) -> list[str]:
    table_names = await _override(_discover_provider_directory_artifact_scope_tables)(schema)
    for table_name in table_names:
        await monolith_attr("_provider_directory_profile_capacity_status")(
            f"DROP TABLE IF EXISTS {monolith_attr('_qt')(schema, table_name)};"
        )
    return table_names


@contextlib.asynccontextmanager
async def _provider_directory_artifact_scope_guard(schema: str) -> AsyncGenerator[None]:
    """Serialize scoped table ownership so prefix cleanup cannot reap live work."""
    async with _override(_provider_directory_artifact_build_guard)(
        schema,
        "provider_directory_artifact_scope",
    ):
        yield
