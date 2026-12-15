# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Partial overlay caching preserves endpoint fences and source completeness."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from process import entity_address_partial_projection as projection
from tests.entity_address_partial_projection_support import AVAILABLE, native, projection_database


@pytest.mark.asyncio
@pytest.mark.parametrize("prepared", [False, True])
async def test_projection_load_keeps_absent_or_completed_context_untouched(prepared):
    """Repeated preparation must not replace the context already used by readers."""
    active = projection._Projection('"data"."inputs"', '"data"."scope"', '"data"."context"', ("selected",), "run")
    active.context_relation = active.context_target
    active.created_relations.append(active.context_target)
    status = AsyncMock()
    sql = SimpleNamespace(db=SimpleNamespace(status=status))
    token = projection._ACTIVE.set(active if prepared else None)
    try:
        await projection.prepare_load(sql, "data", AVAILABLE, "affected_groups")
        status.assert_not_called()
        assert projection._ACTIVE.get() is (active if prepared else None)
        assert active.context_relation == active.context_target
        assert active.created_relations == [active.context_target]
    finally:
        projection._ACTIVE.reset(token)


@pytest.mark.asyncio
@pytest.mark.parametrize("desired", [False, True])
async def test_partial_projection_preserves_scoped_and_all_source_rows(monkeypatch, desired):
    from tests.entity_address_partial_projection_support import assert_projection_parity

    await assert_projection_parity(monkeypatch, desired)


@pytest.mark.asyncio
async def test_other_sources_exclude_only_the_refreshed_tuple(monkeypatch):
    async with projection_database(monkeypatch) as (database, schema):
        relation = f'"{schema}".scope'
        await database.status(
            f"CREATE TABLE {relation} AS SELECT 'selected' AS source_id, 'endpoint' AS endpoint_id, "
            "'run' AS run_id, 'current' AS dataset_id"
        )
        exclude = SimpleNamespace(scope_relation=relation, source_ids=("selected",), run_id="run")
        selected = """SELECT * FROM (VALUES
            ('selected','run','current'), ('selected','run','other'), ('selected','run','other'),
            ('sibling','run','current'), ('selected','previous','current')
        ) s(source_id,run_id,dataset_id)"""
        ctes = projection._scope_ctes(native, selected, exclude)
        remaining = await database.all(f"WITH {','.join(ctes)} SELECT * FROM dataset_scope")
        assert sorted(tuple(row) for row in remaining) == [
            ("selected", "previous", "current"),
            ("selected", "run", "other"),
            ("selected", "run", "other"),
            ("sibling", "run", "current"),
        ]
        empty = projection._scope_ctes(native, f"SELECT * FROM {relation}", exclude)
        assert await database.scalar(f"WITH {','.join(empty)} SELECT count(*) FROM dataset_scope") == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("with_context", [False, True])
async def test_overlay_shards_keep_cached_and_other_sources_at_bounds(monkeypatch, with_context):
    from tests.entity_address_partial_projection_support import selected_rows

    async with projection_database(monkeypatch) as (database, schema):
        await database.status(f'INSERT INTO "{schema}".affected_groups VALUES(2222222222),(2222222222)')
        expected = native._provider_directory_partial_overlay_source_select(
            schema, AVAILABLE, affected_group_table="affected_groups"
        )
        async with projection.scoped_projection(
            native, schema, "shard_run", AVAILABLE, source_ids=["selected"], run_id="run-a"
        ):
            if with_context:
                await projection.prepare_load(native, schema, AVAILABLE, "affected_groups")
            source = projection.cached_overlay_source(native, schema, AVAILABLE, affected_group_table="affected_groups")
            ranges = [(1111111111, 2222222222), (2222222222, 2222222223)]
            shards = projection.expand_overlay_shards(source, ranges)
            assert len(shards) == 2
            if with_context:
                for alias in ("affected", "npi_context"):
                    assert f"{alias}.npi >= 2222222222 AND {alias}.npi < 2222222223" in shards[1]
            first_rows, second_rows = [await selected_rows(database, shard) for shard in shards]
            assert (len(first_rows), len(second_rows)) == (3, 1)
            assert sorted(first_rows + second_rows) == await selected_rows(database, expected)


@pytest.mark.asyncio
async def test_partial_projection_rolls_back_create_and_cleans_cancelled_consumer(monkeypatch):
    async with projection_database(monkeypatch) as (database, schema):
        with pytest.raises(asyncio.CancelledError):
            async with projection.scoped_projection(
                native, schema, "cancel_run", AVAILABLE, source_ids=["selected"], run_id="run-a"
            ) as relation:
                raise asyncio.CancelledError()
        assert await database.scalar("SELECT to_regclass(:name) IS NULL", name=relation)
        async with database.transaction():
            async with projection.scoped_projection(
                native, schema, "bound_run", AVAILABLE, source_ids=["selected"], run_id="run-a"
            ) as declined:
                assert declined is None


@pytest.mark.parametrize("dataset_ids", [None, ["dataset-a"]])
def test_projection_plan_drives_existing_scope_and_membership_indexes(dataset_ids):
    statement = projection._raw_sql(
        native, "sample", source_ids=["selected"], run_id="run-a", initial_dataset_ids=dataset_ids
    )
    assert "overlay.source_id=scope.source_id AND overlay.last_seen_run_id=scope.run_id" in statement
    assert "OFFSET 0" in statement and "JOIN LATERAL (SELECT 1 FROM" in statement
    assert "member.dataset_id=scope.dataset_id AND member.resource_type=overlay.resource_type" in statement
    assert "AND member.resource_id=overlay.resource_id UNION ALL" in statement
    assert "WHERE overlay.member_record_ids IS NOT NULL" in statement
    assert "member.resource_id = ANY(ARRAY(" in statement
    assert "split_part(expanded.source_record_id, ':', 4)" in statement
    assert "LIMIT 1) membership ON TRUE" in statement
    legacy_join = projection._membership_lateral_sql(
        '"sample"."provider_directory_dataset_resource"', has_member_record_ids=False
    )
    assert "member.resource_id=overlay.resource_id LIMIT 1) membership ON TRUE" in legacy_join
    assert "SELECT overlay.*" not in statement and "npi_address" not in statement
    assert "HAVING count(*)=1" in statement


@pytest.mark.parametrize("prepared", [False, True])
def test_initial_membership_limits_only_resource_branches(prepared):
    from process import provider_directory_named_edition as editions

    named_editions = tuple(
        SimpleNamespace(catalog_schema="sample", schema_name=schema, dataset_id=dataset)
        for schema, dataset in (("chosen", "dataset-a"), ("unrelated", "dataset-b"))
    )
    with editions.address_editions(() if prepared else named_editions):
        selected = projection._initial_membership(
            native, "sample", named_editions if prepared else None, ["dataset-a", "legacy"]
        )
    assert '"chosen"."provider_directory_dataset_resource"' in selected
    assert '"unrelated"' not in selected and "payload_json" not in selected
    assert '"sample"."provider_directory_dataset_resource"' in selected
    assert "dataset_id NOT IN ('dataset-a')" in selected
    assert "member.dataset_id=ANY(ARRAY['dataset-a', 'legacy']" in selected


@pytest.mark.asyncio
@pytest.mark.parametrize("desired", [False, True])
async def test_initial_membership_keeps_every_location_once(monkeypatch, desired):
    async with projection_database(monkeypatch, desired=desired) as (database, schema):
        overlay = native.candidate_preparation.table_name("provider_directory_address_overlay")
        original = projection._initial_membership
        pinned_ids = []

        def capture_pins(builder, catalog, editions, dataset_ids):
            pinned_ids.append(dataset_ids)
            return original(builder, catalog, editions, dataset_ids)

        monkeypatch.setattr(projection, "_initial_membership", capture_pins)
        # Preserve duplicate overlay rows without multiplying them by duplicate memberships.
        await database.status(
            f'INSERT INTO "{schema}".{overlay} SELECT * FROM "{schema}".{overlay} WHERE resource_id=\'one\''
        )
        await database.status(
            f'INSERT INTO "{schema}".provider_directory_dataset_resource VALUES '
            "('dataset-a','PractitionerRole','one'),('dataset-b','PractitionerRole','missing'),"
            "('dataset-a','Location','missing')"
        )
        for source_ids, run, expected in (
            (["selected"], "run-a", ["one", "one", "two"]),
            (["selected"], "absent", []),
            (None, "run-b", ["four", "three"]),
            (["selected", "other"], None, ["four", "one", "one", "three", "two"]),
        ):
            async with projection.scoped_projection(
                native, schema, "multiple_run", AVAILABLE, source_ids=source_ids, run_id=run
            ) as relation:
                assert (
                    await database.scalar(f"SELECT ARRAY(SELECT resource_id FROM {relation} ORDER BY resource_id)")
                    == expected
                )
        assert pinned_ids == [["dataset-a"], [], ["dataset-b"], ["dataset-a", "dataset-b"]]


@pytest.mark.asyncio
@pytest.mark.parametrize("desired", [False, True])
async def test_projection_checks_membership_once_at_build(monkeypatch, desired):
    """A row without dataset membership never enters the projection, so its readers skip the lookup."""
    async with projection_database(monkeypatch, desired=desired) as (database, schema):
        await database.status(f"DELETE FROM \"{schema}\".provider_directory_dataset_resource WHERE resource_id='one'")
        async with projection.scoped_projection(
            native, schema, "membership_run", AVAILABLE, source_ids=["selected"], run_id="run-a"
        ) as relation:
            assert await database.scalar(f"SELECT string_agg(resource_id,',') FROM {relation}") == "two"
            groups = projection.group_input_sql(native, schema)
            assert "provider_directory_dataset_resource" not in groups and "LATERAL" not in groups
            assert await database.scalar(f"SELECT count(*) FROM ({groups}) grouped") == 1
            await projection.prepare_load(native, schema, AVAILABLE, "affected_groups")
            cached = projection._current_rows(native, schema, None)
            assert "provider_directory_dataset_resource" not in cached and "LATERAL" not in cached
            selected = projection.cached_overlay_source(
                native, schema, AVAILABLE, affected_group_table="affected_groups"
            )
            # Only the other sources' rows, read live from the overlay, still join the member relation
            # (once for the representative fast path and once for the collapsed-member fallback).
            assert selected.count("membership ON TRUE") == 1
            assert selected.count("provider_directory_dataset_resource") == 2
            assert await database.scalar(f"SELECT count(*) FROM ({selected}) selected") == 2


@pytest.mark.asyncio
async def test_projection_context_failure_preserves_preexisting_relation(monkeypatch):
    monkeypatch.setattr(
        native.address_batches, "scratch_name", lambda sql, table, purpose: sql._archived_identifier(table, purpose)
    )
    async with projection_database(monkeypatch) as (database, schema):
        await database.status(f'CREATE TABLE "{schema}".collision_run_pd_npi(sentinel int)')
        await database.status(f'INSERT INTO "{schema}".collision_run_pd_npi VALUES(7)')
        with pytest.raises(Exception, match="already exists"):
            async with projection.scoped_projection(
                native, schema, "collision_run", AVAILABLE, source_ids=["selected"], run_id="run-a"
            ):
                await projection.prepare_load(native, schema, AVAILABLE, "affected_groups")
        assert await database.scalar(f'SELECT sentinel FROM "{schema}".collision_run_pd_npi') == 7
        assert await database.scalar("SELECT to_regclass(:name) IS NULL", name=f"{schema}.collision_run_pd_projection")
        assert await database.scalar("SELECT to_regclass(:name) IS NULL", name=f"{schema}.collision_run_pd_scope")


@pytest.mark.asyncio
async def test_partial_projection_plan_prunes_history_and_estimates_pin_scope(monkeypatch):
    from tests.entity_address_partial_projection_support import assert_projection_plan

    await assert_projection_plan(monkeypatch)


@pytest.mark.asyncio
async def test_partial_projection_without_npi_index_keeps_original_sql(monkeypatch):
    async with projection_database(monkeypatch, desired=True) as (database, schema):
        await database.status(f'DROP INDEX "{schema}".desired_overlay_npi_idx')
        async with projection.scoped_projection(
            native, schema, "no_index_run", AVAILABLE, source_ids=["selected"], run_id="run-a"
        ) as declined:
            assert declined is None
            assert (
                projection.cached_overlay_source(native, schema, AVAILABLE, source_ids=["selected"], run_id="run-a")
                is None
            )


@pytest.mark.asyncio
@pytest.mark.parametrize("commit_number", [1, 2])
async def test_partial_projection_commit_cancellation_retires_created_tables(monkeypatch, commit_number):
    from contextlib import asynccontextmanager

    async with projection_database(monkeypatch, desired=True) as (database, schema):
        transaction = database.transaction
        status = database.status
        commits = []
        created_relations = []

        async def record_created(statement, **params):
            result = await status(statement, **params)
            if statement.startswith("CREATE UNLOGGED TABLE "):
                created_relations.append(statement.split()[3])
            return result

        @asynccontextmanager
        async def cancel_after_commit():
            async with transaction() as session:
                yield session
            commits.append(None)
            if len(commits) == commit_number:
                raise asyncio.CancelledError()

        monkeypatch.setattr(database, "transaction", cancel_after_commit)
        monkeypatch.setattr(database, "status", record_created)
        with pytest.raises(asyncio.CancelledError):
            async with projection.scoped_projection(
                native, schema, "commit_run", AVAILABLE, source_ids=["selected"], run_id="run-a"
            ):
                await projection.prepare_load(native, schema, AVAILABLE, "affected_groups")
        assert created_relations
        for relation in created_relations:
            assert await database.scalar("SELECT to_regclass(:name) IS NULL", name=relation)


@pytest.mark.asyncio
async def test_partial_scratch_names_follow_control_context_and_reset():
    import importlib

    directory = importlib.import_module("process.provider_directory_fhir")

    @native.address_batches.scope
    async def names(ctx, task=None):
        return [
            native.address_batches.scratch_name(native, "local_stage", purpose)
            for purpose in ("_pd_scope", "_pd_projection", "_pd_npi")
        ]

    named = await names(
        {"context": {"control_run_id": "scope-owner"}, "control_run_id": "outer-owner"}, task={"run_id": "task-owner"}
    )
    expected_token = directory._address_overlay_stage_owner_token("scope-owner")
    assert len(set(named)) == 3
    assert all(
        directory._is_address_overlay_stage_table_name(name) and name.rsplit("_", 1)[-1].startswith(expected_token)
        for name in named
    )
    unowned = await names({"context": {}}, task={"run_id": "task-owner"})
    assert all(name.startswith("local_stage_pd_") for name in unowned)
    assert len(set(unowned)) == 3
    assert not set(unowned).intersection(await names({"context": {}}))
    assert native.address_batches._OWNER.get() is None


@pytest.mark.asyncio
async def test_unowned_live_inputs_preserve_stale_and_concurrent_tables(monkeypatch):
    async with projection_database(monkeypatch) as (database, schema):
        fields = ",".join(f"{name} varchar" for name in native.address_batches.stage.ADDRESS_FIELDS)
        await database.status(
            f'CREATE TABLE "{schema}".entity_address_unified(entity_type varchar,entity_id varchar,address_key uuid,'
            f"{fields},address_sources varchar[],location_key uuid)"
        )
        await database.status(f'CREATE TABLE "{schema}".shared_stage_pd_live_inputs(sentinel int)')
        await database.status(f'INSERT INTO "{schema}".shared_stage_pd_live_inputs VALUES(7)')
        monkeypatch.setattr(native, "_provider_directory_live_source_filter_sql", lambda *args, **kwargs: "")
        async with native.address_batches._prepared_live(native, schema, "shared_stage", ["selected"]) as first:
            async with native.address_batches._prepared_live(native, schema, "shared_stage", ["selected"]) as second:
                assert first != second
                assert await database.scalar("SELECT to_regclass(:name) IS NOT NULL", name=first)
            assert await database.scalar("SELECT to_regclass(:name) IS NULL", name=second)
            assert await database.scalar("SELECT to_regclass(:name) IS NOT NULL", name=first)
        assert await database.scalar("SELECT to_regclass(:name) IS NULL", name=first)
        assert await database.scalar(f'SELECT sentinel FROM "{schema}".shared_stage_pd_live_inputs') == 7


@pytest.mark.asyncio
async def test_control_named_projection_collision_preserves_existing_table(monkeypatch):
    import importlib

    from sqlalchemy.exc import ProgrammingError

    directory = importlib.import_module("process.provider_directory_fhir")
    existing = directory._address_overlay_stage_table_name("scope-owner")
    monkeypatch.setattr(directory, "_address_overlay_stage_table_name", lambda owner: existing)
    async with projection_database(monkeypatch, desired=True) as (database, schema):
        await database.status(f'CREATE TABLE "{schema}"."{existing}"(sentinel int)')
        await database.status(f'INSERT INTO "{schema}"."{existing}" VALUES(7)')

        @native.address_batches.scope
        async def create(ctx):
            async with projection.scoped_projection(
                native, schema, "local_stage", AVAILABLE, source_ids=["selected"], run_id="run-a"
            ):
                pytest.fail("preexisting table was accepted")

        with pytest.raises(ProgrammingError, match="already exists"):
            await create({"context": {"control_run_id": "scope-owner"}})
        assert await database.scalar(f'SELECT sentinel FROM "{schema}"."{existing}"') == 7
        assert projection.group_input_sql(native, schema) is None


@pytest.mark.parametrize("prepared", [False, True])
def test_partial_projection_reads_one_named_edition_selection(prepared):
    from contextlib import nullcontext

    from process import provider_directory_named_edition as editions

    preparation = native.candidate_preparation
    selected = SimpleNamespace(
        catalog_schema="sample",
        endpoint_id="endpoint",
        dataset_id="dataset",
        schema_name="edition",
        source_ids=("selected",),
    )
    inputs = preparation.ProviderDirectoryAddressPreparationInput(
        dataset_pins=(
            preparation.ProviderDirectoryAddressDatasetPin("selected", "endpoint", "dataset", "a" * 64, "run"),
        ),
        overlay_table="desired_overlay",
        address_alias_generation=0,
    )
    preparation_token = preparation._PREPARATION.set(inputs if prepared else None)
    edition_token = preparation._NAMED_EDITIONS.set((selected,) if prepared else ())
    try:
        with editions.address_editions((selected,)) if not prepared else nullcontext():
            scope = projection._scope_sql(native, "sample", ["selected"], "run")
            overlay_sql = projection._raw_sql(native, "sample", source_ids=["selected"], run_id="run")
        assert '"edition"."provider_directory_endpoint_dataset"' in scope
        assert '"edition"."provider_directory_dataset_resource"' in overlay_sql
        assert "member.dataset_id=scope.dataset_id" in overlay_sql
        assert "member.resource_type=overlay.resource_type" in overlay_sql
        assert "split_part(expanded.source_record_id, ':', 4)" in overlay_sql
        assert "LIMIT 1) membership ON TRUE" in overlay_sql
        if prepared:
            assert "dataset.dataset_hash = pin.dataset_hash" in scope
            assert "dataset.acquisition_root_run_id = pin.run_id" in scope
            assert '"sample"."desired_overlay"' in overlay_sql
        else:
            assert "HAVING count(*)=1" in scope
            assert "dataset_id NOT IN ('dataset')" in scope
    finally:
        preparation._NAMED_EDITIONS.reset(edition_token)
        preparation._PREPARATION.reset(preparation_token)
    assert editions._ADDRESS_EDITIONS.get() == ()
