# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Deterministic sampling and closed compact completion semantics."""

import asyncio
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from process import provider_directory_compact_payload as compact
from process import provider_directory_compact_source_completion as compact_completion
from process import provider_directory_compact_source_storage as layout
from process import provider_directory_generic_candidate as candidate_rows
from process import provider_directory_generic_source_completion as completion
from process import provider_directory_generic_source_storage as storage
from tests.test_provider_directory_generic_candidate import _merge, _resource


async def _stream(resources):
    for resource in resources:
        yield resource


@pytest.mark.asyncio
async def test_changed_outputs_reuse_the_complete_key_reducer(monkeypatch):
    resource_rows = [_resource("same", values=("one",)), _resource("same", values=("two",)), _resource("unchanged")]
    monkeypatch.setattr(compact_completion, "_conflicting_rows", lambda *_args: _stream(resource_rows))
    monkeypatch.setattr(completion, "_resource_callbacks", lambda *_args: (dict, _merge))
    actual_rows = [
        resource
        async for resource in compact_completion._changed_resources(
            None, None, {}, SimpleNamespace(dataset_id="dataset"), None, "keys"
        )
    ]
    assert len(actual_rows) == 1 and actual_rows[0]["resource_id"] == "same"
    assert actual_rows[0]["payload_json"]["values"] == ["one", "two"]


@pytest.mark.asyncio
async def test_reduction_chunks_use_the_existing_copy_byte_bound(monkeypatch):
    resource_rows = [
        {**_resource("same"), "payload_json": {"resource_id": "same", "padding": "x" * 700, "last": index}}
        for index in range(6)
    ]
    monkeypatch.setattr(completion, "COPY_MAX_BYTES", 1200)
    prepared_rows = []

    def prepare(resource):
        prepared_rows.append(resource)
        return resource

    actual_rows = [
        resource
        async for resource in completion._reduced_rows(
            _stream(resource_rows), dataset_id="dataset", prepare=prepare, merge=lambda _previous, incoming: incoming
        )
    ]
    assert actual_rows == [resource_rows[-1]]
    assert len(prepared_rows) > len(resource_rows)


@pytest.mark.asyncio
@pytest.mark.parametrize("boundary", ["rows", "bytes"])
@pytest.mark.parametrize("fail_read", [False, True])
async def test_locator_pages_preserve_order_and_propagate_reconstruction_failure(monkeypatch, boundary, fail_read):
    keys = [{"batch_ordinal": 7, "row_ordinal": index, "read_bytes": 100} for index in range(5)]
    resources = [_resource(str(index)) for index in range(5)]
    monkeypatch.setattr(candidate_rows, "COPY_MAX_ROWS", 2 if boundary == "rows" else 100)
    monkeypatch.setattr(candidate_rows, "COPY_MAX_BYTES", 10000 if boundary == "rows" else 221)
    pages = []

    async def reconstruct(connection, tables, dataset_id, selected):
        assert connection is cursor_connection and tables is payload_tables and dataset_id == "dataset"
        pages.append(list(selected))
        if fail_read and len(pages) == 2:
            raise TimeoutError("payload read interrupted")
        return [resources[key["row_ordinal"]] for key in selected]

    cursor = lambda *_args, **_kwargs: _stream(keys)
    cursor_connection = SimpleNamespace(cursor=cursor)
    payload_tables = object()
    monkeypatch.setattr(compact, "read_compact_payload_keys", reconstruct)
    actual_rows = []

    async def consume():
        async for row in compact_completion._bounded_resources(
            cursor_connection, payload_tables, "dataset", "selected locator query", "argument"
        ):
            actual_rows.append(row)

    if fail_read:
        with pytest.raises(TimeoutError, match="payload read interrupted"):
            await consume()
        assert actual_rows == resources[:2] and pages == [keys[:2], keys[2:4]]
    else:
        await consume()
        assert actual_rows == resources and pages == [keys[:2], keys[2:4], keys[4:]]


@pytest.mark.asyncio
@pytest.mark.parametrize("boundary", ["rows", "bytes"])
@pytest.mark.parametrize("fail_write", [False, True])
async def test_changed_output_batches_bound_copy_and_stop_after_write_failure(monkeypatch, boundary, fail_write):
    resources = [_resource(str(index)) for index in range(5)]
    row_bytes = candidate_rows.copy_record_bytes(
        tuple(
            storage._encoded(resources[0][name]) if name == "payload_json" else resources[0][name]
            for name in candidate_rows.RESOURCE_COLUMNS
        )
    )
    monkeypatch.setattr(candidate_rows, "COPY_MAX_ROWS", 2 if boundary == "rows" else 100)
    monkeypatch.setattr(
        candidate_rows,
        "COPY_MAX_BYTES",
        10000 if boundary == "rows" else candidate_rows.COPY_FRAME_BYTES + 2 * row_bytes,
    )
    visited, batches = [], []
    connection, policy, binding, owner = object(), object(), object(), object()

    async def incoming():
        for row in resources:
            visited.append(row)
            yield row

    async def write(actual_connection, actual_policy, actual_binding, rows, *, session):
        assert session is owner
        assert (actual_connection, actual_policy, actual_binding) == (connection, policy, binding)
        batches.append(list(rows))
        if fail_write:
            raise TimeoutError("output write interrupted")

    monkeypatch.setattr(compact_completion, "_write_overrides", write)
    if fail_write:
        with pytest.raises(TimeoutError, match="output write interrupted"):
            await compact_completion._store_changed_resources(connection, policy, binding, incoming(), session=owner)
        assert batches == [resources[:2]] and visited == resources[:3]
    else:
        await compact_completion._store_changed_resources(connection, policy, binding, incoming(), session=owner)
        assert batches == [resources[:2], resources[2:4], resources[4:]] and visited == resources


@pytest.mark.asyncio
@pytest.mark.parametrize("reused", [1, 2])
async def test_exact_observation_reuse_only_appends_missing_output_payloads(monkeypatch, reused):
    resources = [_resource("first"), _resource("second")]
    aliases, _, _ = compact.prepare_compact_payload_batch(
        resources, dataset_id="dataset", batch_ordinal=5, format_id=compact.FORMAT
    )
    matched_rows = [(*alias, None) for alias in aliases[:reused]]
    binding_by_field = {
        "identity": {"dataset_id": "dataset"},
        "ordinal": 3,
        "tables": {
            root: {"name": "pdgs_" + "a" * 32 + "_" + suffix}
            for root, suffix in {**layout.TABLE_SUFFIXES, "resource_output_aliases": "oa"}.items()
        },
    }
    previous_by_field = deepcopy(binding_by_field)
    connection = SimpleNamespace(execute=AsyncMock(), fetchval=AsyncMock(return_value=8))
    policy = SimpleNamespace(schema="source")
    copy, append = AsyncMock(), AsyncMock()
    monkeypatch.setattr(compact_completion, "_reusable_aliases", AsyncMock(return_value=matched_rows))
    monkeypatch.setattr(compact, "_copy", copy)
    monkeypatch.setattr(storage, "_append_compact_resources", append)
    await compact_completion._write_overrides(connection, policy, binding_by_field, resources, session=object())
    copy.assert_awaited_once_with(
        connection,
        compact_completion._output_tables(policy, binding_by_field),
        "aliases",
        (*compact._ALIAS_COLUMNS, "npi_text"),
        matched_rows,
    )
    assert connection.execute.await_args.args[1:] == ("dataset", ["Organization", "Organization"], ["first", "second"])
    if reused == len(resources):
        connection.fetchval.assert_not_awaited()
        append.assert_not_awaited()
    else:
        connection.fetchval.assert_awaited_once()
        append.assert_awaited_once_with(
            connection,
            policy,
            {
                **binding_by_field,
                "tables": {
                    **binding_by_field["tables"],
                    "resource_aliases": binding_by_field["tables"]["resource_output_aliases"],
                },
            },
            resources[reused:],
            8,
        )
    assert binding_by_field == previous_by_field


@pytest.mark.asyncio
@pytest.mark.parametrize("interruption", [asyncio.CancelledError, TimeoutError])
async def test_reused_alias_copy_interruption_closes_driver_and_invalidates_original_session(monkeypatch, interruption):
    resources = [_resource("first")]
    aliases, _, _ = compact.prepare_compact_payload_batch(
        resources, dataset_id="dataset", batch_ordinal=5, format_id=compact.FORMAT
    )
    binding_by_field = {
        "identity": {"dataset_id": "dataset"},
        "ordinal": 3,
        "tables": {
            root: {"name": "pdgs_" + "a" * 32 + "_" + suffix}
            for root, suffix in {**layout.TABLE_SUFFIXES, "resource_output_aliases": "oa"}.items()
        },
    }
    before = deepcopy(binding_by_field)
    connection = SimpleNamespace(execute=AsyncMock(), fetchval=AsyncMock(), close=AsyncMock(), invalidate=AsyncMock())
    owner = SimpleNamespace(invalidate=AsyncMock())
    failure = interruption()
    append = AsyncMock()
    monkeypatch.setattr(compact_completion, "_reusable_aliases", AsyncMock(return_value=[(*aliases[0], None)]))
    monkeypatch.setattr(compact, "_copy", AsyncMock(side_effect=failure))
    monkeypatch.setattr(storage, "_append_compact_resources", append)
    with pytest.raises(interruption) as raised:
        await compact_completion._write_overrides(
            connection, SimpleNamespace(schema="source"), binding_by_field, resources, session=owner
        )
    assert raised.value is failure and binding_by_field == before
    connection.close.assert_awaited_once_with(timeout=5)
    owner.invalidate.assert_awaited_once_with()
    connection.invalidate.assert_not_awaited()
    connection.fetchval.assert_not_awaited()
    append.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("ordinal", [True, 3, 2**63 - 1])
async def test_output_payload_refuses_invalid_or_reused_sequence_ordinal(monkeypatch, ordinal):
    binding_by_field = {
        "identity": {"dataset_id": "dataset"},
        "ordinal": 3,
        "tables": {
            root: {"name": "pdgs_" + "a" * 32 + "_" + suffix}
            for root, suffix in {**layout.TABLE_SUFFIXES, "resource_output_aliases": "oa"}.items()
        },
    }
    connection = SimpleNamespace(execute=AsyncMock(), fetchval=AsyncMock(return_value=ordinal))
    append = AsyncMock()
    monkeypatch.setattr(compact_completion, "_reusable_aliases", AsyncMock(return_value=[]))
    monkeypatch.setattr(compact, "_copy", AsyncMock())
    monkeypatch.setattr(storage, "_append_compact_resources", append)
    with pytest.raises(ValueError, match="ordinal_exhausted"):
        await compact_completion._write_overrides(
            connection, SimpleNamespace(schema="source"), binding_by_field, [_resource()], session=object()
        )
    append.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("population", [1, 10001])
async def test_sample_is_deterministic_and_accounts_for_coverage(monkeypatch, caplog, population):
    binding_by_field = {
        "identity": {"dataset_id": "dataset", "endpoint_id": "endpoint", "acquisition_root_run_id": "root"},
        "tables": {
            root: {"name": "pdgs_" + "a" * 32 + "_" + suffix}
            for root, suffix in {**layout.TABLE_SUFFIXES, "resource_output_aliases": "oa"}.items()
        },
    }
    sample_rows = [_resource(str(index)) for index in range(min(population, 2))]
    queries = []

    async def selected(_connection, _tables, _dataset, query, *args, by_logical_key=False):
        assert by_logical_key is True
        queries.append((query, args))
        async for resource in _stream(sample_rows):
            yield resource

    checked_rows = []
    monkeypatch.setattr(compact_completion, "_validate_output_keys", AsyncMock())
    monkeypatch.setattr(compact_completion, "_validate_selected_aliases", AsyncMock())
    monkeypatch.setattr(compact_completion, "_bounded_resources", selected)
    monkeypatch.setattr(completion, "_RECHECK_ROWS", 2)
    monkeypatch.setattr(completion, "_resource_callbacks", lambda *_args: (checked_rows.append, None))
    connection = SimpleNamespace(fetchval=AsyncMock(return_value=population))
    with caplog.at_level("INFO", logger=compact_completion.__name__):
        for _ in range(2):
            await compact_completion.validate_output(
                connection,
                SimpleNamespace(schema="source"),
                binding_by_field,
                SimpleNamespace(dataset_id="dataset"),
                None,
            )
    assert queries[0] == queries[1] and "TABLESAMPLE" not in queries[0][0]
    assert len(queries[0][1][0]) == 64 and len(checked_rows) == 2 * len(sample_rows)
    assert f"population={population} sampled={len(sample_rows)} seed=" in caplog.text


@pytest.mark.parametrize(
    "damage", [None, "legacy", "extra", "physical", "suffix", "wrong-schema", "mixed", "unknown-field"]
)
def test_prepared_compact_inventory_is_closed_by_name(damage):
    suffixes_by_root = {
        **layout.TABLE_SUFFIXES,
        "resource_output_aliases": "oa",
        **{root: storage._SUFFIXES[root] for root in storage.RELATIONS},
    }
    binding_by_field = {
        "phase": "prepared",
        "payload_format": compact.FORMAT,
        "storage": {"storage_schema": "source_schema"},
        "auxiliary": None,
        "relationship_sha256": None,
        "tables": {
            root: {"schema": "source_schema", "name": "pdgs_" + "a" * 32 + "_" + suffix}
            for root, suffix in suffixes_by_root.items()
        },
    }
    if damage == "legacy":
        for table in binding_by_field["tables"].values():
            table.pop("schema")
    if damage == "extra":
        binding_by_field["tables"]["unexpected"] = {"name": "extra"}
    if damage == "physical":
        binding_by_field["tables"]["resource_output_aliases"]["oid"] = 1
    if damage == "suffix":
        binding_by_field["tables"][storage.RESOURCE]["name"] = "pdgs_" + "a" * 32 + "_ri"
    if damage in {"wrong-schema", "mixed"}:
        binding_by_field["tables"][storage.RESOURCE]["schema"] = "other_schema"
        if damage == "mixed":
            binding_by_field["tables"]["resource_input"].pop("schema")
    if damage == "unknown-field":
        binding_by_field["tables"][storage.RESOURCE]["unexpected"] = "value"
    if damage in {None, "legacy"}:
        layout.validate_tables(binding_by_field)
        return
    with pytest.raises(ValueError):
        layout.validate_tables(binding_by_field)


@pytest.mark.asyncio
async def test_conflicting_keys_checks_hash_divergence_before_jsonb_expansion():
    executed_statements = []

    async def execute(statement, *arguments):
        executed_statements.append((statement, arguments))

    binding_by_field = {
        "resets": {"*": 0},
        "tables": {root: {"name": "pdgs_" + "b" * 32 + "_" + suffix} for root, suffix in layout.TABLE_SUFFIXES.items()},
    }
    connection = SimpleNamespace(execute=execute)
    conflict_relation = await compact_completion._conflicting_keys(
        connection, SimpleNamespace(schema="source_schema"), binding_by_field
    )
    assert conflict_relation.startswith('"source_schema"."compact_conflicts_')
    assert len(executed_statements) == 3
    create_sql = executed_statements[0][0]
    assert create_sql.startswith(f"CREATE UNLOGGED TABLE {conflict_relation} ")
    assert create_sql.endswith(storage.PRIVATE_HEAP_OPTIONS)
    assert "TEMP" not in create_sql and "pg_temp" not in create_sql
    pass_one_sql = executed_statements[1][0]
    pass_two_sql = executed_statements[2][0]
    assert "count(DISTINCT (payload_hash,coalesce(acquired_resource_sha256,'')))>1" in pass_one_sql
    assert "body_blocks" not in pass_one_sql
    assert "unchecked AS MATERIALIZED" in pass_two_sql
    assert "NOT EXISTS(SELECT FROM " + conflict_relation in pass_two_sql


@pytest.mark.asyncio
@pytest.mark.parametrize("uses_latest_postal", [True, False])
async def test_compact_complete_skips_conflict_pass_and_rebuilds_proofs_for_postal_completion(
    monkeypatch, uses_latest_postal
):
    binding_tables_by_root = {
        root: {"schema": "source_schema", "name": "pdgs_" + "c" * 32 + "_" + suffix}
        for root, suffix in {
            **layout.TABLE_SUFFIXES,
            "resource_output_aliases": "oa",
            **{root: storage._SUFFIXES[root] for root in storage.RELATIONS},
        }.items()
    }
    previous_by_field = {
        "phase": "loading",
        "identity": {"dataset_id": "dataset"},
        "resets": {},
        "ordinal": 1,
        "tables": {root: binding_tables_by_root[root] for root in layout.TABLE_SUFFIXES},
    }
    conflicting_mock = AsyncMock(return_value='"source_schema"."conflicts_1"')
    store_changed_mock = AsyncMock()
    rebuild_mock = AsyncMock()
    store_binding_mock = AsyncMock()
    connection = SimpleNamespace(execute=AsyncMock())
    publisher = SimpleNamespace(connection=connection, policy=SimpleNamespace(schema="source_schema"))
    monkeypatch.setattr(compact_completion, "_prepare_relations", AsyncMock(return_value=binding_tables_by_root))
    monkeypatch.setattr(
        compact_completion, "_find_repeated_keys", AsyncMock(return_value=('"source_schema"."repeated_1"', True))
    )
    monkeypatch.setattr(compact_completion, "_select_latest_aliases", AsyncMock())
    monkeypatch.setattr(compact_completion, "_conflicting_keys", conflicting_mock)
    monkeypatch.setattr(compact_completion, "_changed_resources", lambda *_args: _stream(()))
    monkeypatch.setattr(compact_completion, "_store_changed_resources", store_changed_mock)
    monkeypatch.setattr(compact_completion, "_finish_indexes", AsyncMock())
    monkeypatch.setattr(compact_completion, "validate_storage", AsyncMock())
    monkeypatch.setattr(compact_completion, "validate_output", AsyncMock())
    monkeypatch.setattr(compact_completion.policy_scope, "source_copy_session", lambda: object())
    monkeypatch.setattr(completion, "_uses_latest_observation_merge", lambda *_args: uses_latest_postal)
    monkeypatch.setattr(completion, "_rebuild_latest_proof_shards", rebuild_mock)
    monkeypatch.setattr(storage, "_validate_binding", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(storage, "_store", store_binding_mock)

    completed_by_field = await compact_completion.complete(
        publisher, previous_by_field, SimpleNamespace(dataset_id="dataset"), SimpleNamespace()
    )
    assert completed_by_field["phase"] == "prepared"
    store_binding_mock.assert_awaited_once()
    if uses_latest_postal:
        conflicting_mock.assert_not_awaited()
        store_changed_mock.assert_not_awaited()
        rebuild_mock.assert_awaited_once()
        connection.execute.assert_awaited_once_with('DROP TABLE "source_schema"."repeated_1"')
    else:
        conflicting_mock.assert_awaited_once()
        store_changed_mock.assert_awaited_once()
        rebuild_mock.assert_not_awaited()
        assert [call.args[0] for call in connection.execute.await_args_list] == [
            'DROP TABLE "source_schema"."conflicts_1"',
            'DROP TABLE "source_schema"."repeated_1"',
        ]


@pytest.mark.asyncio
async def test_compact_complete_skips_sort_and_conflicts_when_no_keys_repeat(monkeypatch):
    binding_tables_by_root = {
        root: {"schema": "source_schema", "name": "pdgs_" + "d" * 32 + "_" + suffix}
        for root, suffix in {
            **layout.TABLE_SUFFIXES,
            "resource_output_aliases": "oa",
            **{root: storage._SUFFIXES[root] for root in storage.RELATIONS},
        }.items()
    }
    previous_by_field = {
        "phase": "loading",
        "identity": {"dataset_id": "dataset"},
        "resets": {"*": 0},
        "ordinal": 1,
        "tables": {root: binding_tables_by_root[root] for root in layout.TABLE_SUFFIXES},
    }
    executed_calls = []

    async def execute(statement, *arguments):
        executed_calls.append((statement, arguments))
        return "INSERT 0 0"

    connection = SimpleNamespace(execute=execute, fetchval=AsyncMock(return_value="on"))
    publisher = SimpleNamespace(connection=connection, policy=SimpleNamespace(schema="source_schema"))
    conflicting_mock = AsyncMock()
    store_changed_mock = AsyncMock()
    monkeypatch.setattr(compact_completion, "_prepare_relations", AsyncMock(return_value=binding_tables_by_root))
    monkeypatch.setattr(compact_completion, "_conflicting_keys", conflicting_mock)
    monkeypatch.setattr(compact_completion, "_store_changed_resources", store_changed_mock)
    monkeypatch.setattr(compact_completion, "_finish_indexes", AsyncMock())
    monkeypatch.setattr(compact_completion, "validate_storage", AsyncMock())
    monkeypatch.setattr(compact_completion, "validate_output", AsyncMock())
    monkeypatch.setattr(completion, "_uses_latest_observation_merge", lambda *_args: False)
    monkeypatch.setattr(storage, "_validate_binding", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(storage, "_store", AsyncMock())

    await compact_completion.complete(
        publisher, previous_by_field, SimpleNamespace(dataset_id="dataset"), SimpleNamespace()
    )
    conflicting_mock.assert_not_awaited()
    store_changed_mock.assert_not_awaited()
    output_inserts = [sql for sql, _ in executed_calls if "_oa" in sql and sql.startswith("INSERT INTO ")]
    assert len(output_inserts) == 1
    assert "DISTINCT ON" not in output_inserts[0]
    assert "ORDER BY" not in output_inserts[0]
    assert "dataset_id=$3" in output_inserts[0]
    assert any(sql.startswith('DROP TABLE "source_schema"."compact_repeated_') for sql, _ in executed_calls)


@pytest.mark.asyncio
async def test_finish_indexes_omits_redundant_type_and_payload_hash_indexes(monkeypatch):
    executed_statements = []

    async def execute(statement, *arguments):
        executed_statements.append(statement)

    tables_by_root = {
        root: {"schema": "source_schema", "name": "pdgs_" + "e" * 32 + "_" + suffix}
        for root, suffix in {
            **layout.TABLE_SUFFIXES,
            "resource_output_aliases": "oa",
            storage.WITNESS: "w",
        }.items()
    }
    monkeypatch.setattr(completion, "_indexes", AsyncMock())
    monkeypatch.setattr(storage, "refresh_statistics", AsyncMock())
    await compact_completion._finish_indexes(
        SimpleNamespace(execute=execute),
        SimpleNamespace(schema="source_schema"),
        {"tables": tables_by_root},
    )
    index_statements = [sql for sql in executed_statements if sql.startswith("CREATE INDEX ")]
    assert len(index_statements) == 3
    assert all("(payload_hash)" not in sql for sql in index_statements)
    assert all(
        'ON "source_schema"."pdgs_' + "e" * 32 + '_oa" (resource_type,resource_id)' not in sql
        for sql in index_statements
    )
    assert any('COLLATE "C"' in sql for sql in index_statements)
    assert any("InsurancePlan" in sql for sql in index_statements)
    assert any("npi_text" in sql for sql in index_statements)
