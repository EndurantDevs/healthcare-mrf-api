# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Published resource scopes preserve bounded SQL rollups and temporary workspace cleanup."""

import asyncio
import json
from unittest.mock import AsyncMock, Mock

import pytest

from process import registry_fhir_catalog_reference_rollup as rollup


def report(rows=0, *, last_id=None):
    return {
        "source_rows": rows,
        "reference_rows": rows,
        "without_refs": 0,
        "source_bytes": rows * 256,
        "invalid_rows": 0,
        "invalid_references": 0,
        "last_type": "PractitionerRole" if rows else None,
        "last_id": last_id,
        "resource_counts": json.dumps({"PractitionerRole": rows}) if rows else "{}",
    }


def connection_mock(*, read_only="off", reports=()):
    return Mock(
        is_in_transaction=Mock(return_value=True),
        is_closed=Mock(return_value=False),
        execute=AsyncMock(),
        fetchrow=AsyncMock(side_effect=[{"isolation": "repeatable read", "read_only": read_only}, *reports]),
        fetchval=AsyncMock(return_value=0),
        fetch=AsyncMock(return_value=[]),
    )


@pytest.mark.asyncio
async def test_legacy_reference_rollup_preserves_its_resource_relation_and_cleanup():
    connection = connection_mock(reports=[report()])
    async with rollup.staged_fhir_catalog_references(
        connection, schema_name="source_schema", dataset_id="dataset"
    ) as stage:
        assert stage.accounting.source_rows == 0
        assert [batch async for batch in stage.iter_batches()] == []
    query = connection.fetchrow.await_args_list[1].args[0]
    assert 'FROM "source_schema"."provider_directory_dataset_resource"' in query
    assert "catalog_resources" not in query
    assert connection.execute.await_args_list[0].args[0].startswith("CREATE TEMP TABLE ")
    assert connection.execute.await_args_list[-1].args[0].startswith("DROP TABLE IF EXISTS pg_temp.")
    assert not stage.active


@pytest.mark.asyncio
@pytest.mark.parametrize("plan_tiers", [False, True])
async def test_selected_plan_tier_policy_reaches_native_reference_pages(plan_tiers):
    connection = connection_mock(reports=[report()])
    stage = rollup.staged_plan_tier_references if plan_tiers else rollup.staged_fhir_catalog_references
    async with stage(connection, schema_name="source_schema", dataset_id="dataset") as prepared:
        assert prepared.active
    assert connection.fetchrow.await_args_list[1].args[-1] is plan_tiers


@pytest.mark.asyncio
async def test_published_rollup_uses_global_sql_pages_and_precreated_workspace():
    connection = connection_mock(
        read_only="on", reports=[report(2, last_id="role-002"), report(1, last_id="role-003"), report()]
    )
    connection.is_in_transaction.return_value = False
    connection.fetchval.return_value = 1
    connection.fetch.side_effect = [
        [
            {
                "resource_type": "PractitionerRole",
                "resource_id": "role-001",
                "payload_hash": "a" * 64,
                "reference_ordinal": 0,
                "reference_rows": 3,
                "network_ref": "Organization/network",
            }
        ],
        [],
    ]
    async with rollup.fhir_catalog_reference_workspace(connection) as workspace:
        assert "ON COMMIT PRESERVE ROWS" in connection.execute.await_args.args[0]
        connection.is_in_transaction.return_value = True
        async with rollup.staged_fhir_catalog_references(
            connection,
            schema_name="source_schema",
            dataset_id="dataset",
            resource_relation={"schema": "source_schema", "name": "dataset_resources"},
            workspace=workspace,
            page_rows=2,
            page_bytes=1024,
        ) as stage:
            observations = [observation async for batch in stage.iter_batches() for observation in batch]
            assert stage.accounting.source_rows == stage.accounting.reference_rows == 3
            assert stage.accounting.distinct_references == 1
            assert stage.accounting.resource_counts == {"OrganizationAffiliation": 0, "PractitionerRole": 3}
            assert observations[0].reference_rows == 3 and observations[0].edge.network_resource_id == "network"
        assert not stage.active and workspace.active
        assert connection.execute.await_count == 2
        assert connection.execute.await_args.args[0].startswith("DELETE FROM pg_temp.")
        connection.is_in_transaction.return_value = False
    assert not workspace.active
    assert connection.execute.await_args.args[0].startswith("DROP TABLE IF EXISTS pg_temp.")
    queries = connection.fetchrow.await_args_list[1:]
    for query in queries:
        sql = query.args[0]
        assert 'FROM "source_schema"."dataset_resources"' in sql
        assert "provider_directory_dataset_resource" not in sql
        assert sql.count("LIMIT $5") == 1 and sql.count("sum(source_bytes) OVER") == 1
        assert "jsonb_array_elements" in sql and "GROUP BY resource_type,reference_json::text" in sql
        assert query.args[-4:-2] == (2, 1024)
        assert query.args[-2:] == (rollup.MAX_PAGE_REFERENCES, False)
    assert queries[1].args[3:5] == ("PractitionerRole", "role-002")
    assert queries[2].args[3:5] == ("PractitionerRole", "role-003")
    assert all("payload_json" not in call.args[0] for call in connection.fetch.await_args_list)


@pytest.mark.asyncio
async def test_reference_callbacks_follow_workspace_lifetime():
    connection = connection_mock(read_only="on", reports=[report()])
    connection.is_in_transaction.return_value = False
    async with rollup.fhir_catalog_reference_workspace(connection) as workspace:
        connection.is_in_transaction.return_value = True

        async def read_references():
            async with rollup.staged_fhir_catalog_references(
                connection, schema_name="source_schema", dataset_id="dataset", workspace=workspace
            ) as stage:
                assert [batch async for batch in stage.iter_batches()] == []
                return stage

        closed_stage = await asyncio.create_task(read_references())
        with pytest.raises(rollup.FHIRCatalogReferenceRollupError, match="stage_closed"):
            await anext(closed_stage.iter_batches())
        connection.is_in_transaction.return_value = False
        with pytest.raises(rollup.FHIRCatalogReferenceRollupError, match="transaction_required"):
            await rollup._verify_reference_workspace(connection, workspace)
    connection.is_in_transaction.return_value = True
    connection.fetchrow.side_effect = None
    connection.fetchrow.return_value = {"isolation": "repeatable read", "read_only": "on"}
    with pytest.raises(rollup.FHIRCatalogReferenceRollupError, match="workspace_closed"):
        await rollup._verify_reference_workspace(connection, workspace)


@pytest.mark.asyncio
async def test_reference_expansion_reduces_batch_size_without_counting_the_rejected_page(monkeypatch):
    monkeypatch.setattr(rollup, "MAX_PAGE_REFERENCES", 3)
    oversized_report_by_field = {**report(2, last_id="role-002"), "reference_rows": 4}
    connection = connection_mock(reports=[oversized_report_by_field, report(1, last_id="role-001"), report()])
    async with rollup.staged_fhir_catalog_references(
        connection, schema_name="source_schema", dataset_id="dataset", page_rows=2, page_bytes=1024
    ) as stage:
        assert stage.accounting.source_rows == stage.accounting.reference_rows == 1
    requests = connection.fetchrow.await_args_list[1:]
    assert [request.args[-4:-2] for request in requests] == [(2, 1024), (1, 1024), (1, 1024)]
    assert all(request.args[-2:] == (3, False) for request in requests)
    assert requests[0].args[3:5] == requests[1].args[3:5] == ("", "")
    assert requests[2].args[3:5] == ("PractitionerRole", "role-001")
    assert not stage.active


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "changes,reason", [({"source_bytes": 1025}, "source_page_bounds"), ({"invalid_rows": 1}, "source_page_invalid")]
)
async def test_invalid_reference_page_refuses_output_and_drops_its_owned_stage(changes, reason):
    connection = connection_mock(reports=[{**report(1, last_id="role-001"), **changes}])
    with pytest.raises(ValueError, match=reason):
        async with rollup.staged_fhir_catalog_references(
            connection, schema_name="source_schema", dataset_id="dataset", page_bytes=1024
        ):
            pytest.fail("invalid source page reached output")
    connection.fetch.assert_not_awaited()
    assert connection.execute.await_args.args[0].startswith("DROP TABLE IF EXISTS pg_temp.")


@pytest.mark.asyncio
async def test_workspace_must_be_created_before_the_snapshot_transaction():
    connection = connection_mock()
    with pytest.raises(rollup.FHIRCatalogReferenceRollupError, match="workspace_transaction"):
        async with rollup.fhir_catalog_reference_workspace(connection):
            pytest.fail("workspace created inside an existing snapshot")
    connection.execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_workspace_creation_failure_cleans_owned_name_and_preserves_original_failure():
    connection = connection_mock()
    connection.is_in_transaction.return_value = False
    error = RuntimeError("synthetic stage creation failure")
    connection.execute.side_effect = [error, None]
    with pytest.raises(RuntimeError) as caught:
        async with rollup.fhir_catalog_reference_workspace(connection):
            pytest.fail("failed workspace creation yielded a handle")
    assert caught.value is error
    assert connection.execute.await_count == 2
    assert connection.execute.await_args.args[0].startswith("DROP TABLE IF EXISTS pg_temp.")
    connection.fetchval.assert_not_awaited()


@pytest.mark.asyncio
async def test_workspace_cleanup_does_not_query_a_closed_connection():
    connection = connection_mock()
    connection.is_in_transaction.return_value = False
    connection.fetchval.return_value = 123
    async with rollup.fhir_catalog_reference_workspace(connection) as workspace:
        connection.is_closed.return_value = True
    assert not workspace.active
    assert connection.execute.await_count == 1


@pytest.mark.asyncio
async def test_workspace_cleanup_leaves_failed_transaction_to_its_existing_rollback():
    import asyncpg

    connection = connection_mock()
    connection.is_in_transaction.return_value = False
    connection.fetchval.return_value = 123
    connection.execute.side_effect = [None, asyncpg.InFailedSQLTransactionError("synthetic transaction failure")]
    async with rollup.fhir_catalog_reference_workspace(connection) as workspace:
        assert workspace.active
    assert not workspace.active
    assert connection.execute.await_count == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "arguments",
    [
        {"schema_name": "source_schema;other"},
        {"dataset_id": " padded"},
        {"page_rows": True},
        {"page_bytes": 0},
    ],
)
async def test_reference_rollup_refuses_invalid_bounds_and_identifiers_before_queries(arguments):
    connection = connection_mock()
    options_by_name = {"schema_name": "source_schema", "dataset_id": "dataset", **arguments}
    with pytest.raises(rollup.FHIRCatalogReferenceRollupError):
        async with rollup.staged_fhir_catalog_references(connection, **options_by_name):
            pytest.fail("invalid source page arguments reached staging")
    connection.fetchrow.assert_not_awaited()
    connection.execute.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["no_transaction", "readonly_without_workspace", "unissued_workspace"])
async def test_reference_rollup_requires_pinned_snapshot_and_original_workspace(state):
    connection = connection_mock(read_only="on" if state != "no_transaction" else "off")
    connection.is_in_transaction.return_value = state != "no_transaction"
    options_by_name = {"workspace": {}} if state == "unissued_workspace" else {}
    with pytest.raises(rollup.FHIRCatalogReferenceRollupError):
        async with rollup.staged_fhir_catalog_references(
            connection, schema_name="source_schema", dataset_id="dataset", **options_by_name
        ):
            pytest.fail("unqualified snapshot or workspace reached source reads")
    connection.execute.assert_not_awaited()
    connection.fetch.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("page_rows", [0, True, rollup.MAX_OUTPUT_ROWS + 1])
async def test_stage_output_keeps_its_bounded_page_contract(page_rows):
    connection = connection_mock(reports=[report()])
    async with rollup.staged_fhir_catalog_references(
        connection, schema_name="source_schema", dataset_id="dataset"
    ) as stage:
        with pytest.raises(rollup.FHIRCatalogReferenceRollupError):
            await anext(stage.iter_batches(page_rows=page_rows))
        connection.fetch.assert_not_awaited()
    assert not stage.active


@pytest.mark.asyncio
async def test_one_source_record_cannot_exceed_reference_expansion_budget():
    selected_report_by_field = {**report(1, last_id="role-one"), "reference_rows": rollup.MAX_PAGE_REFERENCES + 1}
    connection = connection_mock(reports=[selected_report_by_field])
    with pytest.raises(rollup.FHIRCatalogReferenceRollupError, match="expansion_bounds"):
        async with rollup.staged_fhir_catalog_references(
            connection, schema_name="source_schema", dataset_id="dataset", page_rows=1
        ):
            pytest.fail("unbounded reference expansion yielded a stage")
    assert connection.execute.await_args.args[0].startswith("DROP TABLE IF EXISTS pg_temp.")
    connection.fetch.assert_not_awaited()


@pytest.mark.asyncio
async def test_single_oversized_record_fails_immediately_even_with_large_page_rows():
    selected_report_by_field = {**report(1, last_id="role-one"), "reference_rows": rollup.MAX_PAGE_REFERENCES + 1}
    connection = connection_mock(reports=[selected_report_by_field])
    with pytest.raises(rollup.FHIRCatalogReferenceRollupError, match="expansion_bounds"):
        async with rollup.staged_fhir_catalog_references(
            connection, schema_name="source_schema", dataset_id="dataset", page_rows=5000
        ):
            pytest.fail("oversized single record did not fail immediately")
    assert connection.fetchrow.await_count == 2


@pytest.mark.asyncio
async def test_adaptive_fetch_rows_shrinks_proportionally_and_recovers_after_calm_pages(monkeypatch):
    monkeypatch.setattr(rollup, "MAX_PAGE_REFERENCES", 10)
    page_ref = json.dumps([["PractitionerRole", '"Organization/net"', "Organization/net", "role-01", "a" * 64, 0, 4]])
    reports = [
        {**report(8, last_id="role-08"), "reference_rows": 40, "page_refs": "[]"},
        {**report(2, last_id="role-02"), "reference_rows": 4, "page_refs": page_ref},
        {**report(2, last_id="role-04"), "reference_rows": 4, "page_refs": page_ref},
        {**report(4, last_id="role-08"), "reference_rows": 4, "page_refs": page_ref},
        {**report(4, last_id="role-12"), "reference_rows": 4, "page_refs": page_ref},
        {**report(), "page_refs": "[]"},
    ]
    connection = connection_mock(reports=reports)
    connection.fetchval.return_value = 1
    async with rollup.staged_fhir_catalog_references(
        connection, schema_name="source_schema", dataset_id="dataset", page_rows=8, page_bytes=4096
    ) as stage:
        assert stage.accounting.source_rows == 12
        assert stage.accounting.reference_rows == 16
        assert stage.accounting.distinct_references == 1
    requested_rows = [call.args[-4] for call in connection.fetchrow.await_args_list[1:]]
    assert requested_rows == [8, 2, 2, 4, 4, 8]
    assert connection.fetchval.await_count == 1
    insert_sql, *columns = connection.fetchval.await_args.args
    assert "unnest(" in insert_sql and "_pages" not in insert_sql
    assert columns[-1] == [16]


@pytest.mark.asyncio
async def test_adaptive_fetch_rows_tracks_byte_capped_pages_without_overfetching():
    reports = [
        {**report(40, last_id="role-40"), "source_bytes": 9900, "page_refs": "[]"},
        {**report(), "page_refs": "[]"},
    ]
    connection = connection_mock(reports=reports)
    async with rollup.staged_fhir_catalog_references(
        connection, schema_name="source_schema", dataset_id="dataset", page_rows=500, page_bytes=10_000
    ) as stage:
        assert stage.accounting.source_rows == 40
        assert stage.accounting.distinct_references == 0
    requested_rows = [call.args[-4] for call in connection.fetchrow.await_args_list[1:]]
    assert requested_rows == [500, 54]
    connection.fetchval.assert_not_awaited()


@pytest.mark.asyncio
async def test_accumulator_spills_to_pages_table_when_distinct_limit_exceeded(monkeypatch):
    monkeypatch.setattr(rollup, "MAX_MEMORY_DISTINCT_REFERENCES", 2)
    monkeypatch.setattr(rollup, "_FLUSH_CHUNK_ROWS", 2)
    first_refs = json.dumps(
        [
            [
                "PractitionerRole",
                f'"Organization/net-{index}"',
                f"Organization/net-{index}",
                "role-01",
                "a" * 64,
                index,
                1,
            ]
            for index in range(3)
        ]
    )
    second_refs = json.dumps(
        [
            ["PractitionerRole", '"Organization/net-0"', "Organization/net-0", "role-02", "b" * 64, 0, 2],
            ["PractitionerRole", '"Organization/net-3"', "Organization/net-3", "role-02", "b" * 64, 1, 1],
        ]
    )
    connection = connection_mock(
        reports=[
            {**report(1, last_id="role-01"), "reference_rows": 3, "page_refs": first_refs},
            {**report(1, last_id="role-02"), "reference_rows": 3, "page_refs": second_refs},
            {**report(), "page_refs": "[]"},
        ]
    )
    connection.fetchval.side_effect = [2, 2, 1, 4]
    async with rollup.staged_fhir_catalog_references(
        connection, schema_name="source_schema", dataset_id="dataset", page_rows=4, page_bytes=4096
    ) as stage:
        assert stage.accounting.distinct_references == 4
    sql_calls = [call.args[0] for call in connection.fetchval.await_args_list]
    assert len(sql_calls) == 4
    assert all("_pages" in sql and "unnest(" in sql for sql in sql_calls[:3])
    assert all(len(call.args[1]) <= 2 for call in connection.fetchval.await_args_list[:3])
    assert "DISTINCT ON(resource_type,reference_key)" in sql_calls[3]


@pytest.mark.asyncio
async def test_accumulator_keeps_repeated_keys_in_memory_at_limit(monkeypatch):
    monkeypatch.setattr(rollup, "MAX_MEMORY_DISTINCT_REFERENCES", 2)
    page_refs = json.dumps(
        [
            ["PractitionerRole", '"Organization/net-0"', "Organization/net-0", "role-01", "a" * 64, 0, 1],
            ["PractitionerRole", '"Organization/net-1"', "Organization/net-1", "role-01", "a" * 64, 1, 2],
        ]
    )
    connection = connection_mock(
        reports=[
            {**report(1, last_id="role-01"), "reference_rows": 3, "page_refs": page_refs},
            {**report(1, last_id="role-02"), "reference_rows": 3, "page_refs": page_refs},
            {**report(), "page_refs": "[]"},
        ]
    )
    connection.fetchval.return_value = 2
    async with rollup.staged_fhir_catalog_references(
        connection, schema_name="source_schema", dataset_id="dataset", page_rows=4, page_bytes=4096
    ) as stage:
        assert stage.accounting.distinct_references == 2
    assert connection.fetchval.await_count == 1
    insert_sql, *columns = connection.fetchval.await_args.args
    assert "unnest(" in insert_sql and "_pages" not in insert_sql
    assert columns[-1] == [2, 4]


def _compact_v2_summary_row(**overrides):
    resolved_refs = json.dumps(
        [
            ["PractitionerRole", '"Organization/net-1"', "Organization/net-1", "role-01", "a" * 64, 0, 3],
        ]
    )
    row = {
        "source_rows": 4,
        "source_bytes": 1024,
        "state_zero_rows": 0,
        "without_refs": 1,
        "reference_rows": 3,
        "invalid_rows": 0,
        "needs_fallback": False,
        "distinct_references": 1,
        "est_json_bytes": 512,
        "missing_join": 0,
        "invalid_refs": 0,
        "resource_counts": json.dumps({"PractitionerRole": 4}),
        "resolved_refs": resolved_refs,
    }
    row.update(overrides)
    return row


def _asyncpg_connection_double(*, fetch_result, fetchval_result=1):
    import asyncpg

    class _AsyncpgConnectionDouble(asyncpg.Connection):
        def __init__(self):
            self.fetch = AsyncMock(return_value=fetch_result)
            self.fetchrow = AsyncMock(side_effect=AssertionError("fetchrow must not be called on asyncpg connection"))
            self.fetchval = AsyncMock(return_value=fetchval_result)

        def __del__(self):
            return None

    return _AsyncpgConnectionDouble()


@pytest.mark.asyncio
async def test_compact_v2_stage_uses_fetch_parallel_row(monkeypatch):
    from process import provider_directory_compact_edition as compact_edition
    from process import provider_directory_compact_payload as compact_payload
    from process import registry_fhir_catalog_compact_rollup as compact_rollup

    tables = compact_payload.CompactPayloadTables(
        "compact_v2_schema",
        compact_edition.OUTPUT_ALIASES,
        compact_edition.REFERENCE_SETS,
        compact_edition.BODY_BLOCKS,
        compact_edition.SHARED_BODIES,
        compact_edition.REFERENCE_TOKENS,
        is_v2=True,
    )
    monkeypatch.setattr(compact_rollup, "compact_edition_tables", AsyncMock(return_value=tables))
    summary = _compact_v2_summary_row()

    # Live asyncpg connection must use fetch() (max_rows=0) instead of fetchrow() to preserve parallel query.
    live_conn = _asyncpg_connection_double(fetch_result=[summary], fetchval_result=1)

    live_accounting = await compact_rollup.try_fill_compact_v2_stage(
        live_conn,
        "compact_v2_schema",
        'pg_temp."stage_test"',
        "dataset",
        page_bytes=rollup.DEFAULT_BYTES,
    )
    assert live_conn.fetch.await_count == 1
    assert "WITH grouped AS MATERIALIZED" in live_conn.fetch.await_args.args[0]
    live_conn.fetchrow.assert_not_awaited()
    assert live_accounting.source_rows == 4
    assert live_accounting.reference_rows == 3
    assert live_accounting.distinct_references == 1
    assert live_accounting.source_without_references == 1
    assert live_accounting.source_bytes == 1024
    assert live_accounting.resource_counts == {"OrganizationAffiliation": 0, "PractitionerRole": 4}

    # Lightweight test double (not an asyncpg.Connection) stays compatible via fetchrow().
    double_conn = Mock(
        fetchrow=AsyncMock(return_value=summary),
        fetch=AsyncMock(side_effect=AssertionError("double should use fetchrow via fetch_parallel_row")),
        fetchval=AsyncMock(return_value=1),
    )
    double_accounting = await compact_rollup.try_fill_compact_v2_stage(
        double_conn,
        "compact_v2_schema",
        'pg_temp."stage_test"',
        "dataset",
        page_bytes=rollup.DEFAULT_BYTES,
    )
    assert double_conn.fetchrow.await_count == 1
    double_conn.fetch.assert_not_awaited()
    assert double_accounting == live_accounting


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "overrides,state_zero_fallback,expected_error",
    [
        ({"state_zero_rows": 2}, True, None),
        ({"needs_fallback": True}, False, None),
        ({"missing_join": 1}, False, None),
        ({"distinct_references": rollup.MAX_MEMORY_DISTINCT_REFERENCES + 1}, False, None),
        ({"est_json_bytes": 128 * 1024 * 1024 + 1}, False, None),
        ({"invalid_rows": 1}, False, "source_page_invalid"),
        ({"invalid_refs": 1}, False, "source_page_invalid"),
    ],
)
async def test_try_fill_compact_v2_stage_preserves_all_fallbacks_and_rejections(
    monkeypatch, overrides, state_zero_fallback, expected_error
):
    from process import provider_directory_compact_edition as compact_edition
    from process import provider_directory_compact_payload as compact_payload
    from process import registry_fhir_catalog_compact_rollup as compact_rollup

    tables = compact_payload.CompactPayloadTables(
        "compact_v2_schema",
        compact_edition.OUTPUT_ALIASES,
        compact_edition.REFERENCE_SETS,
        compact_edition.BODY_BLOCKS,
        compact_edition.SHARED_BODIES,
        compact_edition.REFERENCE_TOKENS,
        is_v2=True,
    )
    monkeypatch.setattr(compact_rollup, "compact_edition_tables", AsyncMock(return_value=tables))
    live_conn = _asyncpg_connection_double(
        fetch_result=[_compact_v2_summary_row(**overrides)],
        fetchval_result=state_zero_fallback,
    )

    if expected_error is not None:
        with pytest.raises(rollup.FHIRCatalogReferenceRollupError, match=expected_error):
            await compact_rollup.try_fill_compact_v2_stage(
                live_conn,
                "compact_v2_schema",
                'pg_temp."stage_test"',
                "dataset",
                page_bytes=rollup.DEFAULT_BYTES,
            )
    else:
        accounting = await compact_rollup.try_fill_compact_v2_stage(
            live_conn,
            "compact_v2_schema",
            'pg_temp."stage_test"',
            "dataset",
            page_bytes=rollup.DEFAULT_BYTES,
        )
        assert accounting is None
    assert live_conn.fetch.await_count == 1
    live_conn.fetchrow.assert_not_awaited()
