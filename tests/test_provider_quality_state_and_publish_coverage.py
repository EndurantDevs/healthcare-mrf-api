# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Focused contracts for Provider Profile run-state and atomic publication."""

from __future__ import annotations

import asyncio
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from process.provider_quality_parts import publish_helpers, state, table_helpers


class _MemoryRedis:
    def __init__(self) -> None:
        self.values = {}
        self.lists = {}
        self.sets = {}
        self.expired = []
        self.renewed = asyncio.Event()

    async def delete(self, *keys):
        for key in keys:
            self.values.pop(key, None)
            self.lists.pop(key, None)
            self.sets.pop(key, None)

    async def set(self, key, value, *, ex=None, nx=False):
        if nx and key in self.values:
            return 0
        self.values[key] = value
        if ex is not None:
            self.expired.append((key, ex))
        return 1

    async def get(self, key):
        return self.values.get(key)

    async def eval(self, _script, key_count, key, owner, *args):
        assert key_count == 1
        if self.values.get(key) != owner:
            return 0
        if args:
            self.expired.append((key, args[0]))
            self.renewed.set()
            return 1
        self.values.pop(key, None)
        return 1

    async def incrby(self, key, value):
        self.values[key] = int(self.values.get(key, 0)) + value
        return self.values[key]

    async def expire(self, key, ttl):
        self.expired.append((key, ttl))
        return 1

    async def rpush(self, key, value):
        self.lists.setdefault(key, []).append(value)

    async def lrange(self, key, _start, _end):
        return self.lists.get(key, [])

    async def sadd(self, key, value):
        self.sets.setdefault(key, set()).add(value)

    async def srem(self, key, value):
        self.sets.setdefault(key, set()).discard(value)

    async def scard(self, key):
        return len(self.sets.get(key, set()))


class _TakeoverRedis(_MemoryRedis):
    async def get(self, key):
        owner = await super().get(key)
        self.values[key] = "new-owner"
        return owner

    async def eval(self, script, key_count, key, owner, *args):
        self.values[key] = "new-owner"
        return await super().eval(script, key_count, key, owner, *args)


class _FailingRenewRedis(_MemoryRedis):
    async def eval(self, *_args):
        raise RuntimeError("redis unavailable")


class _HangingRenewRedis(_MemoryRedis):
    def __init__(self) -> None:
        super().__init__()
        self.attempts = 0

    async def eval(self, *_args):
        self.attempts += 1
        await asyncio.Event().wait()


class _Transaction:
    def __init__(self, database):
        self.database = database

    async def __aenter__(self):
        self.database.is_in_transaction = True
        return self

    async def __aexit__(self, *_exception_info):
        self.database.is_in_transaction = False
        return False


class _PublishDatabase:
    def __init__(self, scalar_values=(), all_rows_by_query=None) -> None:
        self.statements = []
        self.scalar_values = list(scalar_values)
        self.all_rows_by_query = list(all_rows_by_query or ())
        self.is_in_transaction = False

    def transaction(self):
        return _Transaction(self)

    async def status(self, statement, **_parameters):
        self.statements.append(str(statement))
        return 1

    async def scalar(self, statement, **_parameters):
        self.statements.append(str(statement))
        return self.scalar_values.pop(0) if self.scalar_values else False

    async def all(self, statement, **_parameters):
        self.statements.append(str(statement))
        return self.all_rows_by_query.pop(0) if self.all_rows_by_query else []


def _publish_classes():
    live_classes = []
    stage_classes_by_name = {}
    for ordinal, name in enumerate(
        ("Qpp", "Svi", "CmsPublic", "Measure", "Domain", "Score", "Episode", "Affiliation", "Feature")
    ):
        live_class = type(
            f"Live{name}",
            (),
            {
                "__main_table__": f"live_{ordinal}",
                "__my_initial_indexes__": ({"index_elements": ("npi",), "name": f"live_{ordinal}_npi"},),
                "__my_additional_indexes__": (
                    {"index_elements": ()},
                    {"index_elements": ("year",)},
                ),
            },
        )
        stage_class = type(
            live_class.__name__,
            (),
            {"__tablename__": f"stage_{ordinal}"},
        )
        live_classes.append(live_class)
        stage_classes_by_name[live_class.__name__] = stage_class
    return tuple(live_classes), stage_classes_by_name


@pytest.mark.asyncio
async def test_materialize_state_tracks_phases_progress_and_duration(
    monkeypatch,
    caplog,
) -> None:
    redis = _MemoryRedis()
    monkeypatch.setattr(state.time, "time", lambda: 100.0)
    await state._reset_materialize_state(redis, "run")
    await state._set_materialize_phase(redis, "run", "load", total=3)
    assert await state._get_materialize_phase(redis, "run") == "load"
    assert await state._get_materialize_progress(redis, "run") == (3, 0, 0)
    await state._is_new_materialize_shard_completion(redis, "run", "load:0", phase="load")
    await state._mark_materialize_done(redis, "run")
    await state._mark_materialize_failed(redis, "run")
    assert await state._get_materialize_progress(redis, "run") == (3, 1, 1)
    monkeypatch.setattr(state.time, "time", lambda: 103.25)
    assert await state._get_materialize_phase_elapsed_seconds(redis, "run") == 3.25
    await state._record_materialize_phase_duration(redis, "run", "load", -2.0)
    await state._record_materialize_phase_duration(redis, "run", "load", 4.0)
    redis.lists[state._mat_phase_duration_key("run", "load")].append("invalid")
    with caplog.at_level(logging.INFO, logger="process.provider_quality"):
        await state._log_materialize_phase_summary(redis, "run", "load", total=3, done=2, failed=1)
    assert "shard_sec_median=2.000" in caplog.text


@pytest.mark.asyncio
async def test_materialize_elapsed_and_empty_summary_fallbacks(
    monkeypatch,
    caplog,
) -> None:
    redis = _MemoryRedis()
    redis.values[state._mat_phase_started_at_key("run")] = b"bad"
    assert await state._get_materialize_phase_elapsed_seconds(redis, "run") == 0.0
    redis.values[state._mat_phase_started_at_key("run")] = b"-1"
    assert await state._get_materialize_phase_elapsed_seconds(redis, "run") == 0.0
    redis.values[state._mat_phase_started_at_key("run")] = b"200"
    monkeypatch.setattr(state.time, "time", lambda: 100.0)
    assert await state._get_materialize_phase_elapsed_seconds(redis, "run") == 0.0
    with caplog.at_level(logging.INFO, logger="process.provider_quality"):
        await state._log_materialize_phase_summary(redis, "run", "empty", total=0, done=0, failed=0)
    assert "phase=empty total=0" in caplog.text
    assert state._decode_redis_str(b"bytes") == "bytes"
    assert state._decode_redis_str(None) == ""


@pytest.mark.asyncio
async def test_run_state_initialization_progress_and_increment() -> None:
    redis = _MemoryRedis()
    await state._init_run_state(redis, "run", 2)
    assert await state._get_run_progress(redis, "run", 9) == (2, 0)
    await state._increment_total_chunks(redis, "run", 0)
    await state._increment_total_chunks(redis, "run", 3)
    await state._mark_chunk_done(redis, "run", "chunk-a")
    assert await state._get_run_progress(redis, "run", 9) == (5, 1)
    empty = _MemoryRedis()
    assert await state._get_run_progress(empty, "missing", 7) == (7, 0)
    assert state._safe_int(None, 8) == 8
    assert state._safe_int(object(), 6) == 6


@pytest.mark.asyncio
async def test_mark_chunk_done_retries_then_succeeds(monkeypatch) -> None:
    attempts = []
    sleeps = []

    async def flaky_mark(_redis, _run_id, _chunk_id):
        attempts.append(True)
        if len(attempts) < 3:
            raise RuntimeError("temporary")

    async def record_sleep(delay):
        sleeps.append(delay)

    monkeypatch.setattr(state, "_mark_chunk_done", flaky_mark)
    monkeypatch.setattr(state.asyncio, "sleep", record_sleep)
    await state._mark_chunk_done_with_retry(object(), "run", "chunk")
    assert len(attempts) == 3
    assert sleeps == sorted(sleeps)


@pytest.mark.asyncio
async def test_mark_chunk_done_exhausts_retries(monkeypatch) -> None:
    async def failed_mark(_redis, _run_id, _chunk_id):
        raise ValueError("permanent")

    async def no_wait(_delay):
        return None

    monkeypatch.setattr(state, "_mark_chunk_done", failed_mark)
    monkeypatch.setattr(state.asyncio, "sleep", no_wait)
    with pytest.raises(ValueError, match="permanent"):
        await state._mark_chunk_done_with_retry(object(), "run", "chunk")


@pytest.mark.asyncio
async def test_mark_chunk_done_accepts_a_zero_retry_budget(monkeypatch) -> None:
    monkeypatch.setattr(state, "PROVIDER_QUALITY_MARK_DONE_RETRIES", 0)
    await state._mark_chunk_done_with_retry(object(), "run", "chunk")


@pytest.mark.asyncio
async def test_finalize_lock_claim_and_release_are_owner_fenced() -> None:
    redis = _MemoryRedis()
    assert await state._has_finalize_lock(redis, "run")
    assert await state._has_finalize_lock(redis, "run")
    assert await state._has_global_finalize_lock(redis, "owner")
    assert await state._has_global_finalize_lock(redis, "owner")
    assert not await state._has_global_finalize_lock(redis, "other")
    await state._release_global_finalize_lock(redis, "other")
    assert state.PROVIDER_QUALITY_GLOBAL_FINALIZE_LOCK_KEY in redis.values
    await state._release_global_finalize_lock(redis, "owner")
    assert state.PROVIDER_QUALITY_GLOBAL_FINALIZE_LOCK_KEY not in redis.values


@pytest.mark.asyncio
async def test_global_finalize_lock_release_cannot_delete_a_new_owner() -> None:
    redis = _TakeoverRedis()
    lock_key = state.PROVIDER_QUALITY_GLOBAL_FINALIZE_LOCK_KEY
    redis.values[lock_key] = "owner"

    await state._release_global_finalize_lock(redis, "owner")

    assert redis.values[lock_key] == "new-owner"


@pytest.mark.asyncio
async def test_global_finalize_lock_renews_and_fails_closed_on_owner_loss(
    monkeypatch,
) -> None:
    redis = _MemoryRedis()
    lock_key = state.PROVIDER_QUALITY_GLOBAL_FINALIZE_LOCK_KEY
    redis.values[lock_key] = "owner"
    monkeypatch.setattr(
        state,
        "PROVIDER_QUALITY_GLOBAL_FINALIZE_LOCK_REFRESH_SECONDS",
        0,
    )
    has_reached_publication = False

    with pytest.raises(RuntimeError, match="lease lost"):
        async with state._maintain_global_finalize_lock(redis, "owner"):
            await asyncio.wait_for(redis.renewed.wait(), timeout=1)
            redis.values[lock_key] = "new-owner"
            await asyncio.sleep(1)
            has_reached_publication = True

    assert not has_reached_publication
    assert asyncio.current_task().cancelling() == 0
    assert redis.values[lock_key] == "new-owner"
    expected_expiration = (
        lock_key,
        state.PROVIDER_QUALITY_GLOBAL_FINALIZE_LOCK_TTL_SECONDS,
    )
    assert expected_expiration in redis.expired


@pytest.mark.asyncio
async def test_global_finalize_lock_renewal_error_fails_closed(monkeypatch) -> None:
    redis = _FailingRenewRedis()
    monkeypatch.setattr(
        state,
        "PROVIDER_QUALITY_GLOBAL_FINALIZE_LOCK_REFRESH_SECONDS",
        0,
    )

    with pytest.raises(RuntimeError, match="lease lost"):
        async with state._maintain_global_finalize_lock(redis, "owner"):
            await asyncio.Event().wait()


@pytest.mark.asyncio
async def test_global_finalize_lock_hung_renewal_cannot_outlive_deadline(
    monkeypatch,
) -> None:
    redis = _HangingRenewRedis()
    monkeypatch.setattr(
        state,
        "PROVIDER_QUALITY_GLOBAL_FINALIZE_LOCK_REFRESH_SECONDS",
        0,
    )
    monkeypatch.setattr(
        state,
        "PROVIDER_QUALITY_GLOBAL_FINALIZE_LOCK_TTL_SECONDS",
        0.01,
    )

    async def wait_for_deadline() -> None:
        with pytest.raises(RuntimeError, match="lease lost"):
            async with state._maintain_global_finalize_lock(redis, "owner"):
                await asyncio.Event().wait()

    await asyncio.wait_for(wait_for_deadline(), timeout=1)
    assert redis.attempts == 1


@pytest.mark.asyncio
async def test_global_finalize_lock_preserves_external_cancellation() -> None:
    redis = _MemoryRedis()
    has_entered = asyncio.Event()

    async def hold_lease() -> None:
        async with state._maintain_global_finalize_lock(redis, "owner"):
            has_entered.set()
            await asyncio.Event().wait()

    lease_task = asyncio.create_task(hold_lease())
    await has_entered.wait()
    lease_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await lease_task


@pytest.mark.asyncio
async def test_global_finalize_lock_without_redis_is_noop() -> None:
    has_entered = False
    async with state._maintain_global_finalize_lock(None, "owner"):
        has_entered = True
    assert has_entered


def _patch_publish_models(monkeypatch, live_classes):
    model_names = (
        "PricingQppProvider",
        "PricingSviZcta",
        "PricingCmsPublicMeasure",
        "PricingProviderQualityMeasure",
        "PricingProviderQualityDomain",
        "PricingProviderQualityScore",
        "PricingProviderEpisodeProfile",
        "PricingProviderFacilityAffiliation",
    )
    for model_name, live_class in zip(
        model_names,
        live_classes[:-1],
        strict=True,
    ):
        monkeypatch.setattr(publish_helpers, model_name, live_class)
    monkeypatch.setattr(
        publish_helpers,
        "_cohort_model_classes",
        lambda: (live_classes[-1],),
    )


def _configure_long_feature_stage(feature_class, feature_stage):
    """Exercise both primary and custom index renames with a long stage name."""

    delattr(feature_class, "__my_initial_indexes__")
    feature_class.__my_additional_indexes__ = (
        {
            "index_elements": ("year", "procedure_code"),
            "name": "quality_feature_lookup_idx",
            "staging_name": "feature_lookup",
        },
    )
    feature_stage.__tablename__ = "pricing_provider_quality_measure_abcdefghijkl_12345678x"
    staged_feature_primary = table_helpers._index_name_for_table(
        feature_stage.__tablename__,
        f"{feature_stage.__tablename__}_idx_primary",
    )
    staged_feature_index = table_helpers._index_name_for_table(
        feature_stage.__tablename__,
        f"{feature_stage.__tablename__}_feature_lookup",
    )
    return staged_feature_primary, staged_feature_index


@pytest.mark.asyncio
async def test_publish_renames_all_tables_and_indexes(monkeypatch) -> None:
    """Keep table and index swaps, the generation, and the taxonomy marker atomic."""

    live_classes, stage_classes_by_name = _publish_classes()
    feature_class = live_classes[-1]
    staged_feature_primary, staged_feature_index = _configure_long_feature_stage(
        feature_class, stage_classes_by_name[feature_class.__name__]
    )
    database = _PublishDatabase()
    _patch_publish_models(monkeypatch, live_classes)
    monkeypatch.setattr(publish_helpers, "db", database)
    monkeypatch.setattr(publish_helpers, "_is_table_available", lambda *_args: _async(True))
    monkeypatch.setattr(
        publish_helpers,
        "_archived_identifier",
        lambda identifier: f"archived_{identifier}",
    )
    published_generations = []

    async def publish_generation(database, *, importer_id, schema_name):
        assert database.is_in_transaction
        published_generations.append((importer_id, schema_name))

    async def mark_inputs_changed(schema, execute, *tables):
        assert database.is_in_transaction
        assert published_generations == [("provider-quality", schema)]
        assert tables == ("pricing_provider_quality_feature",)
        await execute(f"MARK TAXONOMY INPUT CHANGE IN {schema}")

    mark = AsyncMock(side_effect=mark_inputs_changed)
    monkeypatch.setattr(publish_helpers, "mark_procedure_taxonomy_inputs_changed", mark)
    monkeypatch.setattr(
        publish_helpers,
        "publish_local_reference_family_generation",
        publish_generation,
    )
    await publish_helpers._publish_by_table_rename(stage_classes_by_name, "mrf")
    statements = "\n".join(database.statements)
    assert "ALTER TABLE IF EXISTS mrf.live_0 RENAME TO live_0_old" in statements
    assert "ALTER INDEX IF EXISTS mrf.stage_0_idx_primary" in statements
    assert "archived_live_0_npi" in statements
    assert "live_0_year_idx" in statements
    assert (f"ALTER INDEX IF EXISTS mrf.{staged_feature_primary} RENAME TO live_8_idx_primary") in statements
    assert (f"ALTER INDEX IF EXISTS mrf.{staged_feature_index} RENAME TO quality_feature_lookup_idx") in statements
    mark.assert_awaited_once_with("mrf", database.status, "pricing_provider_quality_feature")
    assert statements.endswith("MARK TAXONOMY INPUT CHANGE IN mrf")
    assert database.is_in_transaction is False


async def _async(value):
    return value


@pytest.mark.asyncio
async def test_publish_refuses_a_missing_stage(monkeypatch) -> None:
    live_classes, stage_classes_by_name = _publish_classes()
    _patch_publish_models(monkeypatch, live_classes)
    monkeypatch.setattr(publish_helpers, "db", _PublishDatabase())
    monkeypatch.setattr(publish_helpers, "_is_table_available", lambda *_args: _async(False))
    publish_generation = AsyncMock()
    mark = AsyncMock()
    monkeypatch.setattr(publish_helpers, "mark_procedure_taxonomy_inputs_changed", mark)
    monkeypatch.setattr(
        publish_helpers,
        "publish_local_reference_family_generation",
        publish_generation,
    )
    with pytest.raises(RuntimeError, match="Staging table missing"):
        await publish_helpers._publish_by_table_rename(stage_classes_by_name, "mrf")
    publish_generation.assert_not_awaited()
    mark.assert_not_awaited()


@pytest.mark.asyncio
async def test_insert_run_metadata_captures_counts_and_sources(monkeypatch) -> None:
    database = _PublishDatabase((11, b"12", "bad", 14, 15))
    inserted_rows = []

    async def capture_rows(rows, model, *, rewrite):
        inserted_rows.extend(rows)
        assert model is publish_helpers.PricingQualityRun
        assert rewrite is False

    monkeypatch.setattr(publish_helpers, "db", database)
    monkeypatch.setattr(publish_helpers, "_push_objects_with_retry", capture_rows)
    await publish_helpers._insert_run_metadata(
        "mrf",
        "run",
        "import",
        {
            "year": "bad",
            "sources": {
                "qpp_provider": ["qpp"],
                "svi_zcta": ["svi"],
            },
        },
        status="ready",
    )
    assert inserted_rows[0]["qpp_rows"] == 11
    assert inserted_rows[0]["svi_rows"] == 12
    assert inserted_rows[0]["measure_rows"] == 0
    assert inserted_rows[0]["domain_rows"] == 14
    assert inserted_rows[0]["score_rows"] == 15
    assert inserted_rows[0]["year"] == publish_helpers.PROVIDER_QUALITY_MAX_YEAR
    assert inserted_rows[0]["status"] == "ready"


@pytest.mark.asyncio
async def test_publish_mirrors_reader_grants_before_swap_and_verifies_after(monkeypatch) -> None:
    """Stage grant mirroring runs before the swap transaction and preserves hyphenated role names."""
    from process.stage_grant_helpers import mirror_stage_table_grants, verify_published_table_select_grants

    live_classes, stage_classes_by_name = _publish_classes()
    single_live = (live_classes[0],)
    stage_by_name = {live_classes[0].__name__: stage_classes_by_name[live_classes[0].__name__]}
    database = _PublishDatabase(
        scalar_values=[True],
        all_rows_by_query=[
            [("api-reader.ro", "SELECT", False), ("analyst ", "SELECT", True), ("export_ro", "SELECT", False)],
            [],
        ],
    )
    monkeypatch.setattr(publish_helpers, "_published_models", lambda: single_live)
    monkeypatch.setattr(publish_helpers, "db", database)
    monkeypatch.setattr(publish_helpers, "_is_table_available", lambda *_args: _async(True))
    monkeypatch.setattr(publish_helpers, "publish_local_reference_family_generation", AsyncMock())
    monkeypatch.setattr(publish_helpers, "mark_procedure_taxonomy_inputs_changed", AsyncMock())
    monkeypatch.delenv("HLTHPRT_DB_READER_USER", raising=False)
    monkeypatch.delenv("HLTHPRT_SNAPSHOT_EXPORT_READER_USER", raising=False)
    monkeypatch.delenv("HLTHPRT_DB_READER_ROLES", raising=False)

    await publish_helpers._publish_by_table_rename(stage_by_name, "mrf")
    grant_idx = next(
        idx for idx, stmt in enumerate(database.statements) if 'GRANT SELECT ON TABLE "mrf"."stage_0"' in stmt
    )
    rename_idx = next(idx for idx, stmt in enumerate(database.statements) if "RENAME TO live_0_old" in stmt)
    assert grant_idx < rename_idx
    assert any('TO "api-reader.ro";' in stmt for stmt in database.statements)
    assert any('TO "analyst " WITH GRANT OPTION;' in stmt for stmt in database.statements)
    assert any('TO "export_ro";' in stmt for stmt in database.statements)

    monkeypatch.setenv("HLTHPRT_DB_READER_USER", "api-reader.ro")
    first_pub_db = _PublishDatabase(scalar_values=[False], all_rows_by_query=[[("api-reader.ro",)]])
    expected = await mirror_stage_table_grants(first_pub_db, "mrf", (("live_0", "stage_0"),))
    assert expected == {"live_0": frozenset({"api-reader.ro"})}

    broken_db = _PublishDatabase(all_rows_by_query=[[("api-reader.ro",)]])
    with pytest.raises(RuntimeError, match="missing roles: api-reader.ro"):
        await verify_published_table_select_grants(broken_db, "mrf", {"live_0": frozenset({"api-reader.ro"})})


@pytest.mark.asyncio
async def test_post_swap_grant_verification_timeout_never_replays_swap(monkeypatch) -> None:
    """A lock timeout during post-swap grant verification must propagate without replaying the swap."""
    live_classes, stage_classes_by_name = _publish_classes()
    single_live = (live_classes[0],)
    stage_by_name = {live_classes[0].__name__: stage_classes_by_name[live_classes[0].__name__]}
    swap_mock = AsyncMock()
    verify_mock = AsyncMock(side_effect=RuntimeError("55p03 lock timeout during verify"))
    monkeypatch.setattr(publish_helpers, "_published_models", lambda: single_live)
    monkeypatch.setattr(publish_helpers, "_is_table_available", lambda *_args: _async(True))
    monkeypatch.setattr(
        publish_helpers, "mirror_stage_table_grants", AsyncMock(return_value={"live_0": frozenset({"r"})})
    )
    monkeypatch.setattr(publish_helpers, "_publish_swap_once", swap_mock)
    monkeypatch.setattr(publish_helpers, "verify_published_table_select_grants", verify_mock)

    with pytest.raises(RuntimeError, match="lock timeout"):
        await publish_helpers._publish_by_table_rename(stage_by_name, "mrf")
    swap_mock.assert_awaited_once()
    verify_mock.assert_awaited_once()
