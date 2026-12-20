# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit tests for address overlay progress, ownership, cleanup, and partition-compat guards."""

from __future__ import annotations

import asyncio
import importlib
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from api import provider_profile_snapshot as snapshot
from api.provider_directory_dataset_sql import location_status_query
from api.provider_directory_overlay_members import _member_expansion_sql
from process import entity_address_candidate_preparation as preparation
from process import entity_address_partial_projection as partial_projection
from process import native_publication_read_access as read_access
from process import provider_directory_address_overlay_collapse as overlay_collapse
from process import provider_directory_address_overlay_keys as overlay_keys
from process import provider_directory_address_overlay_role_parallel as role_parallel
from process import provider_directory_address_overlay_schema as overlay_schema
from process import provider_directory_serving_recovery_receipts as recovery_receipts

fhir = importlib.import_module("process.provider_directory_fhir")


def test_extract_fhir_record_source_ids_requires_all_valid():
    valid = (
        "provider_directory_fhir:practitioner_role:src-b:role-1:loc-1",
        "provider_directory_fhir:practitioner_role:src-a:role-2:loc-2",
        "provider_directory_fhir:practitioner_role:src-b:role-3:loc-3",
    )
    assert overlay_collapse.extract_fhir_record_source_ids(valid) == ("src-a", "src-b")
    assert overlay_collapse.extract_fhir_record_source_ids([*valid, "legacy:src-c:1"]) is None
    assert overlay_collapse.extract_fhir_record_source_ids(["provider_directory_fhir:role::r1"]) is None
    assert overlay_collapse.extract_fhir_record_source_ids([]) is None


def test_record_lookups_add_source_filter_only_when_pruning_enabled():
    unpruned_expand = _member_expansion_sql("mrf.provider_directory_address_overlay", "mrf", ())
    pruned_expand = _member_expansion_sql("mrf.provider_directory_address_overlay", "mrf", (), prune_source_ids=True)
    assert "overlay_source_ids" not in unpruned_expand
    assert "AND overlay.source_id = ANY(:overlay_source_ids)" in pruned_expand

    unpruned_status = str(location_status_query("mrf", "mrf.provider_directory_address_overlay"))
    pruned_status = str(location_status_query("mrf", "mrf.provider_directory_address_overlay", prune_source_ids=True))
    assert "overlay_source_ids" not in unpruned_status
    assert "AND overlay.source_id = ANY(:overlay_source_ids)" in pruned_status


def test_expand_overlay_ctid_shards_scopes_leaf_tableoid():
    """Sharded leaf predicates keep tableoid, sanitize quoted colons, and preserve type casts."""
    sql = f"SELECT * FROM mrf.provider_directory_address_overlay AS overlay WHERE true{preparation._FULL_OVERLAY_CTID_LINE}"
    constraint = "((source_id)::text = ANY (ARRAY['src:one'::text, 'src_two'::text]))"
    shards = partial_projection.expand_overlay_ctid_shards(
        sql,
        [(0, 10), (10, None)],
        leaf_oid=999,
        partition_constraint=constraint,
    )
    assert len(shards) == 2
    assert (
        "overlay.tableoid = 999::oid AND (((source_id)::text = ANY (ARRAY[('src' || chr(58) || 'one')::text"
        in shards[0]
    )
    assert "AND overlay.ctid >= '(0,0)'::tid AND overlay.ctid < '(10,0)'::tid" in shards[0]
    assert "AND overlay.ctid >= '(10,0)'::tid" in shards[1]
    assert "'src:one'" not in shards[0]
    single = partial_projection.expand_overlay_ctid_shards(
        sql, [], leaf_oid=555, partition_constraint="((source_id)::text = 'a'::text)"
    )
    assert single == [
        sql.replace(
            preparation._FULL_OVERLAY_CTID_LINE,
            "\n               AND overlay.tableoid = 555::oid AND (((source_id)::text = 'a'::text))\n",
            1,
        )
    ]


def test_stage_table_name_prefers_active_build_scope_over_query_run_id():
    scope_token = overlay_keys._BUILD_SCOPE.set(("run_active_control", None))
    try:
        table_name = fhir._address_overlay_stage_table_name("run_stale_parent")
    finally:
        overlay_keys._BUILD_SCOPE.reset(scope_token)
    expected_prefix = (
        f"{fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_PREFIX}_"
        f"{fhir._address_overlay_stage_owner_token('run_active_control')}"
    )
    assert table_name.startswith(expected_prefix)


@pytest.mark.asyncio
async def test_run_bounded_reports_throttled_progress_and_handles_none_results():
    reported_messages: list[str] = []

    async def report(message: str) -> None:
        reported_messages.append(message)

    token = overlay_keys._BUILD_SCOPE.set(("run_test", report))
    try:

        async def job_none():
            await asyncio.sleep(0.01)
            return None

        results = await role_parallel._run_bounded(
            [lambda: job_none(), lambda: job_none(), lambda: job_none()],
            concurrency=2,
            progress_stage="building indexes",
            progress_unit="indexes",
            throttle_seconds=0.0,
            heartbeat_enabled=True,
        )
    finally:
        overlay_keys._BUILD_SCOPE.reset(token)

    assert results == [None, None, None]
    assert any("building indexes" in msg and "indexes" in msg for msg in reported_messages)
    assert not any("3/3" in msg for msg in reported_messages)


@pytest.mark.asyncio
async def test_run_bounded_runs_heartbeat_when_sequential(monkeypatch):
    reported_messages: list[str] = []

    async def report(message: str) -> None:
        reported_messages.append(message)

    real_sleep = asyncio.sleep

    async def fast_sleep(_delay: float) -> None:
        await real_sleep(0.005)

    monkeypatch.setattr(role_parallel.asyncio, "sleep", fast_sleep)
    token = overlay_keys._BUILD_SCOPE.set(("run_seq", report))
    try:

        async def slow_job():
            await real_sleep(0.03)
            return 5

        worker_values = await role_parallel._run_bounded(
            [lambda: slow_job()],
            concurrency=1,
            progress_stage="practitioner_role stage1",
            progress_unit="chunks",
            throttle_seconds=0.0,
            heartbeat_enabled=True,
        )
    finally:
        overlay_keys._BUILD_SCOPE.reset(token)

    assert worker_values == [5]
    assert any("practitioner_role stage1 0/1 chunks" in msg for msg in reported_messages)


@pytest.mark.asyncio
async def test_cleanup_scans_past_retained_unowned_stages_and_caps_drops(monkeypatch):
    unowned_tables = [f"{fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_PREFIX}_{i:022x}" for i in range(20)]
    orphan_token = fhir._address_overlay_stage_owner_token("run_old")
    orphan_tables = [
        f"{fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_PREFIX}_{orphan_token}{i:010x}" for i in range(18)
    ]
    current = (
        f"{fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_PREFIX}_"
        f"{fhir._address_overlay_stage_owner_token('run_cur')}{'0' * 10}"
    )

    monkeypatch.setattr(
        fhir.db,
        "all",
        AsyncMock(
            side_effect=[
                [("run_old", "succeeded", True)],
                [(name,) for name in (*unowned_tables, *orphan_tables, current)],
            ]
        ),
    )
    dropped = AsyncMock()
    monkeypatch.setattr(fhir.db, "status", dropped)

    metrics = await fhir._cleanup_orphan_address_overlay_stages("mrf", current_stage_table=current)

    assert metrics["unowned_stage_retained"] == 20
    assert metrics["current_stage_retained"] == 1
    assert metrics["removed"] == fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_CLEANUP_LIMIT
    assert dropped.await_count == fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_CLEANUP_LIMIT


@pytest.mark.asyncio
async def test_cleanup_skips_busy_orphan_on_lock_timeout_and_continues(monkeypatch):
    orphan_token = fhir._address_overlay_stage_owner_token("run_old")
    busy_table = f"{fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_PREFIX}_{orphan_token}{'0' * 10}"
    free_table = f"{fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_PREFIX}_{orphan_token}{'1' * 10}"
    current = (
        f"{fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_PREFIX}_"
        f"{fhir._address_overlay_stage_owner_token('run_cur')}{'0' * 10}"
    )

    class LockTimeoutError(Exception):
        pgcode = "55P03"

    monkeypatch.setattr(
        fhir.db,
        "all",
        AsyncMock(side_effect=[[("run_old", "succeeded", True)], [(busy_table,), (free_table,), (current,)]]),
    )
    monkeypatch.setattr(fhir.db, "status", AsyncMock(side_effect=[LockTimeoutError("lock timeout"), None]))

    metrics = await fhir._cleanup_orphan_address_overlay_stages("mrf", current_stage_table=current)

    assert metrics["active_stage_retained"] == 1
    assert metrics["removed"] == 1
    assert metrics["current_stage_retained"] == 1


@pytest.mark.asyncio
async def test_size_helpers_include_plain_heap_fallback_sql(monkeypatch):
    from process import provider_directory_address_overlay_verify as overlay_verify

    captured_queries: list[str] = []

    async def fake_first(sql: str, **_kwargs):
        captured_queries.append(sql)
        return (100, 50, 150)

    fake_fhir = SimpleNamespace(db=SimpleNamespace(first=fake_first))
    sizes = await overlay_verify.relation_storage_bytes(fake_fhir, "mrf.provider_directory_address_overlay")
    assert sizes == {"table_bytes": 100, "indexes_bytes": 50, "total_bytes": 150}
    assert "pg_relation_size(CAST(:rel AS regclass))" in captured_queries[0]
    assert "pg_indexes_size(CAST(:rel AS regclass))" in captured_queries[0]
    assert "pg_total_relation_size(CAST(:rel AS regclass))" in captured_queries[0]


@pytest.mark.asyncio
async def test_expand_ctid_overlay_selects_does_not_duplicate_unrelated_sources(monkeypatch):
    from process import entity_address_source_sharding as sharding

    unrelated = "SELECT * FROM mrf.npi_address"
    overlay_sql = f"SELECT * FROM mrf.provider_directory_address_overlay AS overlay WHERE true{preparation._FULL_OVERLAY_CTID_LINE}"
    fake_native = SimpleNamespace(candidate_preparation=preparation)
    monkeypatch.setattr(
        sharding,
        "_overlay_leaf_ctid_plans",
        AsyncMock(
            return_value=[
                (101, "((source_id)::text = 'a'::text)", [(0, 10), (10, None)]),
                (202, "((source_id)::text = 'b'::text)", [(0, None)]),
            ]
        ),
    )

    expanded, uses_ctid = await sharding._expand_ctid_overlay_selects(
        fake_native,
        "mrf",
        [unrelated, overlay_sql],
        {"provider_directory_address_overlay": True},
        source_table_shards=3,
    )
    assert uses_ctid is True
    assert expanded.count(unrelated) == 1
    assert len(expanded) == 4
    assert sum("tableoid = 101::oid" in sql and "((source_id)::text = 'a'::text)" in sql for sql in expanded) == 2
    assert sum("tableoid = 202::oid" in sql and "((source_id)::text = 'b'::text)" in sql for sql in expanded) == 1


@pytest.mark.asyncio
async def test_estimate_scoped_role_rows_uses_bounded_index_probe_and_savepoint():
    """Scoped role row probe guards on a leading source_id btree index and bounds rows in a savepoint."""
    from contextlib import asynccontextmanager

    events: list[tuple[str, dict]] = []

    @asynccontextmanager
    async def tx():
        events.append(("savepoint_enter", {}))
        yield
        events.append(("savepoint_exit", {}))

    async def fake_scalar(sql: str, **kwargs):
        events.append((sql, kwargs))
        return True if "SELECT EXISTS (" in sql else 42

    fake_fhir = SimpleNamespace(
        db=SimpleNamespace(
            _transaction_binding=lambda: object(),
            transaction=tx,
            scalar=fake_scalar,
            status=AsyncMock(),
        )
    )
    estimate = await role_parallel._estimate_scoped_role_rows(
        fake_fhir, "mrf.provider_directory_practitioner_role", ["new_unstats_source"], limit=250_000
    )
    assert estimate == 42
    assert events[0][0] == "savepoint_enter"
    assert events[-1][0] == "savepoint_exit"
    index_probe_sql = events[1][0]
    assert "idx.indkey[0]" in index_probe_sql
    assert "att.attname = 'source_id'" in index_probe_sql
    sample_probe_sql, sample_kwargs = next((sql, kw) for sql, kw in events if "LIMIT :row_limit" in sql)
    assert "pg_stats" not in sample_probe_sql
    assert sample_kwargs["row_limit"] == 250_000
    assert sample_kwargs["source_ids"] == ["new_unstats_source"]
    assert (
        await role_parallel._estimate_scoped_role_rows(
            fake_fhir, "mrf.provider_directory_practitioner_role", ["src-1"], limit=0
        )
        is None
    )

    async def is_index_missing(_sql: str, **_kwargs):
        return False

    fake_fhir.db.scalar = is_index_missing
    assert (
        await role_parallel._estimate_scoped_role_rows(
            fake_fhir, "mrf.provider_directory_practitioner_role", ["src-1"], limit=250_000
        )
        is None
    )


@pytest.mark.asyncio
async def test_install_prepared_stage_checks_kind_before_retain_overlay(monkeypatch):
    stage = fhir.ProviderDirectoryPreparedArtifactStage(
        schema="mrf",
        stage_table="stage_plain",
        target_relation=fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
        rename_stage_indexes=AsyncMock(),
    )
    retain_mock = AsyncMock()
    monkeypatch.setattr(fhir.serving_recovery, "retain_overlay", retain_mock)
    monkeypatch.setattr(fhir, "_provider_directory_relation_attribute", AsyncMock(side_effect=["p", "r"]))

    with pytest.raises(RuntimeError, match="cannot replace partitioned provider_directory_address_overlay"):
        await fhir._install_provider_directory_prepared_stage(stage)
    retain_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_partitioned_publication_clears_child_read_grants():
    executed_queries: list[str] = []

    def _rows(live_name):
        return [
            dict(
                name=live_name,
                oid=11,
                relowner=19,
                relkind="p",
                relpersistence="p",
                relrowsecurity=False,
                relforcerowsecurity=False,
            ),
            dict(
                name="stage_p",
                oid=12,
                relowner=19,
                relkind="p",
                relpersistence="p",
                relrowsecurity=False,
                relforcerowsecurity=False,
            ),
        ]

    async def fake_execute(sql: str):
        executed_queries.append(str(sql))

    conn = SimpleNamespace(
        is_in_transaction=lambda: True,
        fetch=AsyncMock(
            side_effect=[
                _rows("provider_directory_address_overlay"),
                _rows("provider_directory_address_overlay"),
                [],
                [{"leaf_relation": '"mrf"."leaf_0"'}],
                [{"column_name": None, "grantee": 42, "rolname": "extra_reader", "privilege_type": "SELECT"}],
                [],
            ]
        ),
        execute=fake_execute,
    )
    await read_access.preserve_publication_reads(
        conn, schema="mrf", live_table="provider_directory_address_overlay", stage_table="stage_p"
    )
    assert any('REVOKE SELECT ON TABLE "mrf"."leaf_0" FROM "extra_reader" CASCADE' in sql for sql in executed_queries)


@pytest.mark.asyncio
async def test_make_relation_read_only_revokes_child_writes():
    from process import entity_address_publication_permissions as permissions

    permission_queries: list[str] = []

    async def perm_execute(stmt, _params=None):
        sql = str(stmt)
        permission_queries.append(sql)
        if "SELECT relkind::text" in sql:
            return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: ["p"]))
        if "pg_partition_tree" in sql:
            return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: ['"mrf"."leaf_0"']))
        return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: []))

    fake_session = SimpleNamespace(in_transaction=lambda: True, execute=perm_execute)
    await permissions.make_relation_read_only(fake_session, "mrf", "stage_p")
    assert any(
        'REVOKE INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER ON TABLE "mrf"."leaf_0"' in sql
        for sql in permission_queries
    )


@pytest.mark.asyncio
async def test_run_bounded_propagates_cancel_during_heartbeat_shutdown(monkeypatch):
    entered_heartbeat_cleanup = asyncio.Event()
    allow_heartbeat_exit = asyncio.Event()
    original_gather = role_parallel.asyncio.gather

    async def fake_worker():
        return 2

    async def delayed_gather(*aws, **kwargs):
        if kwargs.get("return_exceptions") and len(aws) == 1:
            entered_heartbeat_cleanup.set()
            await allow_heartbeat_exit.wait()
        return await original_gather(*aws, **kwargs)

    monkeypatch.setattr(role_parallel.asyncio, "gather", delayed_gather)
    parent = asyncio.create_task(
        role_parallel._run_bounded(
            [lambda: fake_worker()],
            concurrency=2,
            progress_stage="practitioner_role stage1",
            progress_unit="chunks",
            throttle_seconds=60.0,
            heartbeat_enabled=True,
        )
    )
    await entered_heartbeat_cleanup.wait()
    parent.cancel()
    await asyncio.sleep(0)
    allow_heartbeat_exit.set()
    with pytest.raises(asyncio.CancelledError):
        await parent


@pytest.mark.asyncio
async def test_cutover_cancels_pre_promotion_with_cleanup(monkeypatch):
    dropped_tables: list[str] = []

    async def fake_drop(stage_ref: str) -> None:
        dropped_tables.append(stage_ref)

    monkeypatch.setattr(fhir, "_drop_address_overlay_stage_best_effort", fake_drop)
    monkeypatch.setattr(
        fhir, "_prepare_provider_directory_artifact_stage", AsyncMock(side_effect=asyncio.CancelledError())
    )
    monkeypatch.setattr(fhir, "_retry_provider_directory_artifact_promotion", AsyncMock())

    with pytest.raises(asyncio.CancelledError):
        await fhir._cutover_provider_directory_artifact_stage(
            schema="mrf",
            stage_table="stage_cancel",
            target_relation=fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
            rename_stage_indexes=AsyncMock(),
        )
    assert dropped_tables == ['"mrf"."stage_cancel"']


@pytest.mark.asyncio
async def test_drop_orphan_stage_preserves_outer_tx_lock_timeout():
    from contextlib import asynccontextmanager

    statements: list[str] = []

    @asynccontextmanager
    async def tx():
        statements.append("BEGIN_SP")
        yield
        statements.append("END_SP")

    async def fake_scalar(sql: str, **_kwargs):
        return "5s"

    async def fake_status(sql: str, **_kwargs):
        statements.append(sql)

    fake_fhir = SimpleNamespace(
        _qt=lambda s, t: f'"{s}"."{t}"',
        _is_provider_directory_artifact_cutover_retryable=lambda _exc: False,
        LOGGER=SimpleNamespace(warning=lambda *_args, **_kwargs: None),
        db=SimpleNamespace(
            engine=object(),
            _transaction_binding=lambda: object(),
            transaction=tx,
            scalar=fake_scalar,
            status=fake_status,
        ),
    )
    from process import provider_directory_address_overlay_stage_ops as overlay_stage_ops

    outcome = await overlay_stage_ops.drop_orphan_stage_with_lock_timeout(fake_fhir, "mrf", "stage_old")
    assert outcome == "removed"
    assert statements == [
        "BEGIN_SP",
        "SET LOCAL lock_timeout = '100ms';",
        'DROP TABLE IF EXISTS "mrf"."stage_old";',
        "SET LOCAL lock_timeout = '5s';",
        "END_SP",
    ]


@pytest.mark.asyncio
async def test_create_overlay_indexes_uses_run_bounded_at_concurrency_one(monkeypatch):
    from process import provider_directory_address_overlay_alias_fast as alias_fast

    bounded_calls: list[dict] = []

    async def fake_run_bounded(factories, concurrency, **kwargs):
        bounded_calls.append({"count": len(factories), "concurrency": concurrency, **kwargs})
        return [None for _ in factories]

    monkeypatch.setattr(alias_fast, "_uses_real_database", lambda _fhir: True)
    monkeypatch.setattr(alias_fast, "_has_outer_transaction", lambda _fhir: False)
    monkeypatch.setattr(alias_fast, "configured_stage_index_concurrency", lambda _fhir: 1)
    monkeypatch.setattr(role_parallel, "_is_admitted_overlay_build", lambda _fhir: False)
    monkeypatch.setattr(role_parallel, "_run_bounded", fake_run_bounded)
    monkeypatch.setattr(
        alias_fast,
        "overlay_index_statements",
        lambda *_args, **_kwargs: ["CREATE INDEX idx_a ON stage_t (a)"],
    )
    fake_fhir = SimpleNamespace(
        PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE="provider_directory_address_overlay",
        db=SimpleNamespace(status=AsyncMock()),
    )
    await alias_fast.create_overlay_indexes(fake_fhir, "mrf", "stage_t", parallel=True)
    assert len(bounded_calls) == 1
    assert bounded_calls[0]["concurrency"] == 1
    assert bounded_calls[0]["heartbeat_enabled"] is True


@pytest.mark.asyncio
async def test_ensure_address_overlay_rejects_bad_partition_key():
    fake_dir = SimpleNamespace(
        PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE="provider_directory_address_overlay",
        PROVIDER_DIRECTORY_ADDRESS_OVERLAY_INDEX_SUFFIXES=("source_record_idx",),
        _qt=lambda s, t: f'"{s}"."{t}"',
        _address_overlay_index_name=lambda t, s: f"{t}_{s}",
        address_overlay_coordinate_columns_sql=lambda s: "",
        address_overlay_formatted_address_columns_sql=lambda s: "",
        address_overlay_premise_key_column_sql=lambda s: "",
        address_overlay_member_column_sql=lambda s: "",
        _create_provider_directory_address_overlay_indexes=AsyncMock(),
        db=SimpleNamespace(
            first=AsyncMock(
                return_value=(
                    ["source_record_id", "lat", "long"],
                    ["provider_directory_address_overlay_source_record_idx"],
                    "p",
                    "HASH (source_id)",
                    True,
                )
            ),
            status=AsyncMock(),
        ),
    )
    with pytest.raises(RuntimeError, match="unsupported partition topology"):
        await overlay_schema.ensure_address_overlay_table(fake_dir, "mrf")


@pytest.mark.asyncio
async def test_assert_staged_overlay_allows_valid_partitioned_root_sql(monkeypatch):
    captured_queries: list[str] = []

    async def is_staged_overlay_valid(sql: str, **_kwargs):
        captured_queries.append(sql)
        return True

    fake_native = SimpleNamespace(_address_alias_generation=AsyncMock(return_value=7))
    monkeypatch.setattr(preparation, "_native", lambda: fake_native)
    monkeypatch.setattr(preparation, "_preparation_scalar", is_staged_overlay_valid)
    inputs = SimpleNamespace(address_alias_generation=7, overlay_table="provider_directory_address_overlay")
    await preparation._assert_staged_overlay("mrf", inputs)
    assert "LIST (source_id)" in captured_queries[0]
    assert "pt.level = 1" in captured_queries[0]
    assert "lc.relpersistence = 'p'" in captured_queries[0]
    assert "i.indisvalid AND i.indisready AND i.indislive" in captured_queries[0]


@pytest.mark.asyncio
async def test_drain_overlay_stage_drop_runs_inline_when_tx_bound():
    from process import provider_directory_address_overlay_stage_ops as overlay_stage_ops

    observed_tasks: list[asyncio.Task] = []
    caller_task = asyncio.current_task()

    async def fake_drop(_stage_ref: str) -> None:
        observed_tasks.append(asyncio.current_task())

    fake_fhir = SimpleNamespace(
        db=SimpleNamespace(_transaction_binding=lambda: object()),
        _drop_address_overlay_stage_best_effort=fake_drop,
    )
    await overlay_stage_ops.drain_overlay_stage_drop_on_cancel(fake_fhir, '"mrf"."stage_tx"')
    assert observed_tasks == [caller_task]


@pytest.mark.asyncio
async def test_install_prepared_stage_refuses_plain_heap_over_partitioned_overlay(monkeypatch):
    stage = fhir.ProviderDirectoryPreparedArtifactStage(
        schema="mrf",
        stage_table="stage_plain",
        target_relation=fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
        rename_stage_indexes=AsyncMock(),
    )
    monkeypatch.setattr(fhir.serving_recovery, "retain_overlay", AsyncMock())
    monkeypatch.setattr(
        fhir,
        "_provider_directory_relation_attribute",
        AsyncMock(side_effect=["p", "r"]),
    )
    status = AsyncMock()
    monkeypatch.setattr(fhir.db, "status", status)

    with pytest.raises(RuntimeError, match="cannot replace partitioned provider_directory_address_overlay"):
        await fhir._install_provider_directory_prepared_stage(stage)
    status.assert_not_awaited()


@pytest.mark.asyncio
async def test_ensure_address_overlay_fails_closed_on_partitioned_drift():
    fake_dir = SimpleNamespace(
        PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE="provider_directory_address_overlay",
        PROVIDER_DIRECTORY_ADDRESS_OVERLAY_INDEX_SUFFIXES=("source_record_idx", "npi_idx"),
        _qt=lambda s, t: f'"{s}"."{t}"',
        _address_overlay_index_name=lambda t, s: f"{t}_{s}",
        address_overlay_coordinate_columns_sql=lambda s: "",
        address_overlay_formatted_address_columns_sql=lambda s: "",
        address_overlay_premise_key_column_sql=lambda s: "",
        address_overlay_member_column_sql=lambda s: "",
        _create_provider_directory_address_overlay_indexes=AsyncMock(),
        db=SimpleNamespace(
            first=AsyncMock(
                return_value=(
                    ["source_record_id", "lat", "long"],
                    ["provider_directory_address_overlay_source_record_idx"],
                    "p",
                    "LIST (source_id)",
                    True,
                )
            ),
            status=AsyncMock(),
        ),
    )
    with pytest.raises(RuntimeError, match="missing required columns"):
        await overlay_schema.ensure_address_overlay_table(fake_dir, "mrf")
    fake_dir.db.status.assert_not_awaited()


@pytest.mark.asyncio
async def test_preserve_publication_reads_allows_partitioned_overlay_only():
    def _rows(live_name):
        return [
            dict(
                name=live_name,
                oid=11,
                relowner=19,
                relkind="p",
                relpersistence="p",
                relrowsecurity=False,
                relforcerowsecurity=False,
            ),
            dict(
                name="stage_p",
                oid=12,
                relowner=19,
                relkind="p",
                relpersistence="p",
                relrowsecurity=False,
                relforcerowsecurity=False,
            ),
        ]

    allowed = SimpleNamespace(
        is_in_transaction=lambda: True,
        fetch=AsyncMock(
            side_effect=[
                _rows("provider_directory_address_overlay"),
                _rows("provider_directory_address_overlay"),
                [],
                [],
                [],
            ]
        ),
        execute=AsyncMock(),
    )
    await read_access.preserve_publication_reads(
        allowed, schema="mrf", live_table="provider_directory_address_overlay", stage_table="stage_p"
    )
    disallowed = SimpleNamespace(
        is_in_transaction=lambda: True,
        fetch=AsyncMock(side_effect=[_rows("other_table")]),
        execute=AsyncMock(),
    )
    with pytest.raises(RuntimeError, match="publication_read_access_custody_changed"):
        await read_access.preserve_publication_reads(
            disallowed, schema="mrf", live_table="other_table", stage_table="stage_p"
        )


def test_serving_recovery_require_heap_allows_partitioned_overlay():
    partitioned_native_by_field = {
        "relname": "provider_directory_address_overlay",
        "topology": {
            "kind": "p",
            "persistence": "p",
            "partition": False,
            "rls": False,
            "force_rls": False,
            "parents": 0,
            "children": 24,
            "hooks": 0,
            "rules": 0,
        },
        "columns": [{"name": "source_id"}],
        "indexes": [{"valid": True, "ready": True, "live": True}],
        "constraints": [{"validated": True}],
    }
    recovery_receipts._require_heap(partitioned_native_by_field, is_partitioned_overlay_allowed=True)
    with pytest.raises(ValueError, match="native_heap_changed"):
        recovery_receipts._require_heap(partitioned_native_by_field, is_partitioned_overlay_allowed=False)


def test_snapshot_sql_allows_overlay_list_source_id_and_locks_only():
    assert "LIST (source_id)" in snapshot._SNAPSHOT_RELATIONS_SQL
    overlay_section = snapshot._SNAPSHOT_RELATIONS_SQL.split("pg_catalog.pg_get_partkeydef(c.oid)='LIST (source_id)'")[
        1
    ]
    assert "AS overlay_partition_root" in overlay_section
    assert "EXISTS(SELECT FROM pg_catalog.pg_inherits WHERE inhparent=c.oid)" not in overlay_section
    assert "provider_directory_address_overlay" in snapshot._OVERLAY_PARTITION_ROOTS


@pytest.mark.asyncio
async def test_overlay_leaf_ctid_plans_reads_via_admission():
    """Leaf ctid plans read partition constraints via admission and skip zero-page leaves."""
    from process import entity_address_source_sharding as sharding

    admission_calls: list[str] = []
    leaf_queries: list[str] = []

    async def fake_read_first(_db, sql: str, **_kwargs):
        admission_calls.append("read_first")
        return SimpleNamespace(_mapping={"relkind": "p", "pages": 0})

    async def fake_read_all(_db, sql: str, **_kwargs):
        admission_calls.append("read_all")
        leaf_queries.append(sql)
        return [
            (111, 0, "((source_id)::text = 'empty'::text)"),
            (222, 10, "((source_id)::text = 'big'::text)"),
        ]

    fake_native = SimpleNamespace(
        db=SimpleNamespace(all=AsyncMock(side_effect=AssertionError("must use preparation_admission.read_all"))),
        candidate_preparation=SimpleNamespace(table_name=lambda name: name),
        preparation_admission=SimpleNamespace(read_first=fake_read_first, read_all=fake_read_all),
    )
    leaf_plans = await sharding._overlay_leaf_ctid_plans(fake_native, "mrf", "provider_directory_address_overlay", 2)
    assert admission_calls == ["read_first", "read_all"]
    assert "pg_get_partition_constraintdef(pt.relid)" in leaf_queries[0]
    assert leaf_plans == [(222, "((source_id)::text = 'big'::text)", [(0, 5), (5, None)])]


@pytest.mark.asyncio
async def test_rollback_bumps_alias_timestamp_when_prior_generation_is_none(monkeypatch):
    from contextlib import asynccontextmanager

    from process import provider_directory_address_overlay_verify as overlay_verify

    status_queries: list[str] = []

    @asynccontextmanager
    async def tx():
        yield

    async def fake_status(sql: str, **_kwargs):
        status_queries.append(sql)

    fake_fhir = SimpleNamespace(
        PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE="provider_directory_address_overlay",
        PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_ATTEMPTS=1,
        PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_LOCK_TIMEOUT="250ms",
        PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_BACKOFF_SECONDS=0.0,
        _bounded_identifier=lambda name: name,
        _qt=lambda s, t: f'"{s}"."{t}"',
        _q=lambda name: f'"{name}"',
        _acquire_provider_directory_artifact_target_lock=AsyncMock(),
        _lock_provider_directory_artifact_tables=AsyncMock(),
        _drop_address_overlay_stage_best_effort=AsyncMock(),
        _is_table_present=AsyncMock(return_value=True),
        _is_provider_directory_artifact_cutover_retryable=lambda _exc: False,
        db=SimpleNamespace(transaction=tx, status=fake_status),
    )
    monkeypatch.setattr(overlay_verify, "rename_overlay_indexes", AsyncMock())
    await overlay_verify.rollback_address_overlay_stage(fake_fhir, "mrf", "stage_rb", restore_alias_generation=None)
    assert any(
        'UPDATE "mrf"."address_alias_artifact_state_v1"' in sql and "updated_at" in sql for sql in status_queries
    )


@pytest.mark.asyncio
async def test_read_office_statuses_handles_empty_and_rejects_unprunable_ids():
    from api.provider_office_status import read_office_statuses

    execute_mock = AsyncMock()
    assert await read_office_statuses(execute_mock, None, "SELECT :overlay_source_ids", [], []) == {}
    execute_mock.assert_not_awaited()
    with pytest.raises(ValueError, match="overlay_source_ids_unavailable"):
        await read_office_statuses(execute_mock, None, "SELECT :overlay_source_ids", ["legacy:1"], [])


def _expected_partition_catalog_rows():
    from process import provider_directory_address_overlay_partitioning as overlay_partitioning

    return [
        (
            f"i{position}",
            signature[0],
            signature[1],
            signature[2],
            signature[3],
            True,
            True,
            True,
            signature[4],
            signature[5],
            list(signature[6]),
            list(signature[7]),
            list(signature[8]),
            list(signature[9]),
            signature[10],
            signature[11],
        )
        for position, signature in enumerate(
            sorted(overlay_partitioning.expected_partition_index_signatures(), key=str)
        )
    ]


def _index_catalog_row(index_name, is_unique, num_cols, columns, opclasses, collations, predicate):
    return (
        index_name,
        "btree",
        is_unique,
        False,
        False,
        True,
        True,
        True,
        num_cols,
        num_cols,
        columns,
        opclasses,
        collations,
        [0] * num_cols,
        predicate,
        None,
    )


def _invalid_partition_index_mutations(valid_rows):
    """Build mutated catalog index row sets that must fail structural signature validation."""

    def replace_matching(column_list, new_tuple):
        return [new_tuple if entry[10] == column_list else entry for entry in valid_rows]

    source_cols = ["source_record_id", "source_id"]
    return (
        replace_matching(
            source_cols,
            _index_catalog_row(
                "i0",
                True,
                3,
                [*source_cols, "npi"],
                ["text_ops", "text_ops", "int8_ops"],
                ["default", "default", ""],
                None,
            ),
        ),
        replace_matching(
            ["phone_number", "npi"],
            _index_catalog_row(
                "i3",
                False,
                2,
                ["phone_number", "npi"],
                ["text_ops", "int8_ops"],
                ["default", ""],
                "(phone_number IS NOT NULL)",
            ),
        ),
        replace_matching(
            ["npi"],
            _index_catalog_row("i4", False, 1, ["npi"], ["uuid_ops"], [""], None),
        ),
        replace_matching(
            source_cols,
            _index_catalog_row(
                "i0", True, 2, source_cols, ["text_ops", "text_ops"], ["default", "default"], "(source_id IS NOT NULL)"
            ),
        ),
    )


@pytest.mark.asyncio
async def test_ensure_address_overlay_accepts_semantic_partitioned_indexes():
    """Partitioned overlay validation requires exact canonical 7-index structural signatures."""
    catalog_row = (
        [
            "lat",
            "long",
            "formatted_address",
            "formatted_address_version",
            "formatted_address_source",
            "premise_key",
            "member_record_ids",
        ],
        ["pdsrv_i_1", "pdsrv_i_2"],
        "p",
        "LIST (source_id)",
        True,
    )
    valid_rows = _expected_partition_catalog_rows()

    def make_dir(index_rows):
        return SimpleNamespace(
            PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE="provider_directory_address_overlay",
            PROVIDER_DIRECTORY_ADDRESS_OVERLAY_INDEX_SUFFIXES=("source_record_idx", "npi_idx"),
            _qt=lambda s, t: f'"{s}"."{t}"',
            _address_overlay_index_name=lambda t, s: f"{t}_{s}",
            address_overlay_coordinate_columns_sql=lambda s: "",
            address_overlay_formatted_address_columns_sql=lambda s: "",
            address_overlay_premise_key_column_sql=lambda s: "",
            address_overlay_member_column_sql=lambda s: "",
            _create_provider_directory_address_overlay_indexes=AsyncMock(),
            db=SimpleNamespace(
                first=AsyncMock(return_value=catalog_row), all=AsyncMock(return_value=index_rows), status=AsyncMock()
            ),
        )

    valid_dir = make_dir(valid_rows)
    await overlay_schema.ensure_address_overlay_table(valid_dir, "mrf")
    valid_dir.db.status.assert_not_awaited()
    for mutated_rows in _invalid_partition_index_mutations(valid_rows):
        with pytest.raises(RuntimeError, match="missing required indexes"):
            await overlay_schema.ensure_address_overlay_table(make_dir(mutated_rows), "mrf")


@pytest.mark.asyncio
async def test_best_effort_stage_drop_bounds_lock_timeout():
    """Best-effort stage drop bounds lock waits in a savepoint and logs lock timeouts without raising."""
    from contextlib import asynccontextmanager

    from process import provider_directory_address_overlay_stage_ops as overlay_stage_ops

    statements: list[str] = []
    warnings: list[str] = []
    settings_by_name = {"lock_timeout": "2s"}
    tx_events: list[str] = []

    @asynccontextmanager
    async def tx():
        tx_events.append("enter")
        try:
            yield
        finally:
            tx_events.append("exit")

    async def fake_status(sql: str, **_kwargs):
        statements.append(sql)
        if "SET LOCAL lock_timeout = '500ms'" in sql:
            settings_by_name["lock_timeout"] = "500ms"
        if sql.startswith("DROP TABLE IF EXISTS"):
            raise RuntimeError("lock timeout")

    async def fake_scalar(sql: str, **_kwargs):
        if "current_setting('lock_timeout')" in sql:
            return settings_by_name["lock_timeout"]
        return None

    fake_fhir = SimpleNamespace(
        LOGGER=SimpleNamespace(warning=lambda msg, *args, **_kw: warnings.append(msg % args if args else msg)),
        db=SimpleNamespace(
            _transaction_binding=lambda: object(),
            transaction=tx,
            status=fake_status,
            scalar=fake_scalar,
        ),
    )
    await overlay_stage_ops.drop_address_overlay_stage_best_effort(fake_fhir, '"mrf"."stage_busy"')
    assert tx_events == ["enter", "exit"]
    assert "SET LOCAL lock_timeout = '500ms';" in statements
    assert any(stmt.startswith("DROP TABLE IF EXISTS") for stmt in statements)
    assert any("stage_busy" in msg for msg in warnings)
