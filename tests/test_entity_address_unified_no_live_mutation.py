# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

import importlib
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

entity_address_unified = importlib.import_module("process.entity_address_unified")


def _shutdown_context(*, refresh_mode: str) -> dict:
    return {
        "import_date": "20260712",
        "context": {
            "run": 1,
            "control_run_id": "run_test",
            "test_mode": False,
            "publish_requested": True,
            "serving_only_refresh": True,
            "refresh_mode": refresh_mode,
            "staged_rows": 100,
        },
    }


def _shutdown_callbacks(events: list[tuple[str, str]]) -> dict[str, object]:
    async def run_sql(statement, **_kwargs):
        events.append(("sql", statement))
        return 0

    async def validate(_db_schema, table_name, _support_stage_classes, **_kwargs):
        events.append(("validate", table_name))
        return {}

    async def validate_geo(_db_schema, table_name):
        events.append(("validate_geo", table_name))
        return 0

    async def materialize_geo(
        db_schema,
        table_name,
        *,
        force,
        context,
        **_kwargs,
    ):
        events.append(
            (
                "sql",
                entity_address_unified._materialize_geo_assurance_sql(
                    db_schema,
                    table_name,
                    force=force,
                ),
            )
        )
        context["invalid_geo_assurance_rows"] = await validate_geo(
            db_schema,
            table_name,
        )
        return 0

    async def publish(*_args, **_kwargs):
        events.append(("publish", "cutover"))

    async def mark(_run_id, *, status, **_kwargs):
        events.append(("status", status))

    async def create_post_publish_indexes(*_args, **_kwargs):
        events.append(("ddl", "post-publish indexes"))

    return {
        "_run_sql_phase": run_sql,
        "_validate_geo_assurance_projection": validate_geo,
        "_materialize_geo_assurance": materialize_geo,
        "_validate_publish_integrity": validate,
        "_publish_staged_entity_address_tables": publish,
        "mark_control_run": mark,
        "_create_post_publish_indexes": create_post_publish_indexes,
    }


def _mock_shutdown_dependencies(monkeypatch, events: list[tuple[str, str]]) -> None:
    @asynccontextmanager
    async def canonical_dependencies(_database, _schema, *, control_context=None):
        yield None

    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_MIN_ROWS", "1")
    monkeypatch.setattr(entity_address_unified, "selected_publication_dependencies", canonical_dependencies)
    monkeypatch.setattr(entity_address_unified.db, "scalar", AsyncMock(return_value=100))
    mocks_by_name = {
        "ensure_database": AsyncMock(),
        "_has_table": AsyncMock(return_value=True),
        "_address_alias_generation": AsyncMock(return_value=0),
        "_drop_stage_secondary_indexes": AsyncMock(return_value=0),
        "_compact_geo_assurance_stage": AsyncMock(return_value="set_logged"),
        "_create_stage_indexes": AsyncMock(),
        "_inherit_archive_coordinates": AsyncMock(return_value={"inherited_rows": 0, "ambiguous_rows": 0}),
        "print_time_info": lambda _started_at: None,
        **_shutdown_callbacks(events),
    }
    for name, replacement in mocks_by_name.items():
        monkeypatch.setattr(entity_address_unified, name, replacement)


@pytest.mark.asyncio
@pytest.mark.parametrize("enabled,test_mode", ((False, False), (True, True), (True, False)))
async def test_finalizer_passes_control_context_only_for_protected_dependency_selection(
    monkeypatch, enabled, test_mode
):
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_PROTECTED_PUBLICATION", str(enabled).lower())
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "mrf")
    monkeypatch.setattr(entity_address_unified, "ensure_database", AsyncMock())
    ctx = _shutdown_context(refresh_mode=entity_address_unified.ENTITY_ADDRESS_REFRESH_MODE_FULL)
    ctx["control_run_id"] = "synthetic_address"
    ctx["context"]["test_mode"] = test_mode
    observed_options = []

    @asynccontextmanager
    async def select(_database, _schema, **options):
        observed_options.append(options)
        raise RuntimeError("synthetic selection boundary")
        yield

    monkeypatch.setattr(entity_address_unified, "selected_publication_dependencies", select)
    with pytest.raises(RuntimeError, match="synthetic selection boundary"):
        await entity_address_unified.publish_entity_address_unified_generation(ctx)
    assert observed_options == ([{"control_context": ctx}] if enabled and not test_mode else [{}])


def _provider_directory_partial_context() -> dict:
    """Build a fenced partial-refresh shutdown context."""

    shutdown_payload = _shutdown_context(
        refresh_mode=(entity_address_unified.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL)
    )
    shutdown_payload["context"].update(
        {
            "partial_provider_directory_dataset_id": "dataset-current",
            "partial_provider_directory_run_id": "run-overlay",
            "partial_provider_directory_scope": "latest-run",
            "partial_provider_directory_source_ids": ["source-current"],
        }
    )
    return shutdown_payload


def _assert_partial_projection_cutover_order(events: list[tuple[str, str]]) -> None:
    """Require coordinate cleanup, projection, validation, then cutover."""

    publish_index = events.index(("publish", "cutover"))
    validation_events = [
        (index, event_detail) for index, (kind, event_detail) in enumerate(events) if kind == "validate"
    ]
    assert len(validation_events) == 1
    validation_index, validation_table = validation_events[0]
    projection_index = next(
        index
        for index, (kind, statement) in enumerate(events)
        if kind == "sql" and "WITH projection_targets AS MATERIALIZED" in statement
    )
    coordinate_clear_index = next(
        index for index, (kind, statement) in enumerate(events) if kind == "sql" and "SET lat = NULL" in statement
    )
    geo_validation_index = next(index for index, (kind, _event_detail) in enumerate(events) if kind == "validate_geo")
    assert coordinate_clear_index < projection_index < geo_validation_index
    assert geo_validation_index < validation_index < publish_index
    assert validation_table != entity_address_unified.EntityAddressUnified.__main_table__
    assert validation_table.startswith("entity_address_unified_")
    assert all(kind not in {"sql", "ddl"} for kind, _event_detail in events[publish_index + 1 :])
    assert [event_detail for kind, event_detail in events if kind == "status"] == ["succeeded"]


@pytest.mark.asyncio
async def test_provider_directory_partial_validates_replacement_stage_before_read_only_cutover(
    monkeypatch,
):
    """Prove partial publication validates the projected replacement stage."""

    events: list[tuple[str, str]] = []
    _mock_shutdown_dependencies(monkeypatch, events)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_MIN_ROWS", "1")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_DEFER_PUBLISH_VALIDATION", "true")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_POST_PUBLISH_INDEX_PROFILE", "all")

    ctx = _provider_directory_partial_context()
    dataset_fence = AsyncMock()
    monkeypatch.setattr(
        entity_address_unified,
        "_assert_current_provider_directory_dataset",
        dataset_fence,
    )
    await entity_address_unified.shutdown(ctx)

    _assert_partial_projection_cutover_order(events)
    assert ctx["context"]["post_publish_index_profile"] == "none"
    dataset_fence.assert_awaited_once_with(
        "mrf",
        source_id="source-current",
        expected_dataset_id="dataset-current",
        expected_root_run_id="run-overlay",
    )


@pytest.mark.asyncio
async def test_deferred_validation_is_read_only_and_precedes_terminal_success(monkeypatch):
    events: list[tuple[str, str]] = []
    _mock_shutdown_dependencies(monkeypatch, events)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_MIN_ROWS", "1")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_DEFER_PUBLISH_VALIDATION", "true")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_POST_PUBLISH_INDEX_PROFILE", "none")

    ctx = _shutdown_context(refresh_mode=entity_address_unified.ENTITY_ADDRESS_REFRESH_MODE_FULL)
    ctx["context"]["stage_reused"] = True
    await entity_address_unified.shutdown(ctx)

    publish_index = events.index(("publish", "cutover"))
    validation_index = events.index(("validate", entity_address_unified.EntityAddressUnified.__main_table__))
    running_index = events.index(("status", "running"))
    succeeded_index = events.index(("status", "succeeded"))

    assert publish_index < running_index < validation_index < succeeded_index
    assert all(kind != "sql" for kind, _value in events[publish_index + 1 :])
    assert ctx["context"]["publish_validation"]["status"] == "complete"
    assert any(
        kind == "sql" and "WITH projection_targets AS MATERIALIZED" in statement and "WHERE TRUE" in statement
        for kind, statement in events
    )


@pytest.mark.asyncio
async def test_protected_address_handoff_follows_indexes_without_ordinary_cutover(monkeypatch):
    from process import entity_address_native_publication as native

    events = []
    _mock_shutdown_dependencies(monkeypatch, events)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_PROTECTED_PUBLICATION", "true")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_MIN_ROWS", "100")
    ctx = _shutdown_context(refresh_mode=entity_address_unified.ENTITY_ADDRESS_REFRESH_MODE_FULL)
    ctx["control_run_id"] = "synthetic_address"
    ctx["context"].update(test_mode=False, serving_only_refresh=False)

    async def handoff(current, **options):
        assert current is ctx
        entity_address_unified._create_stage_indexes.assert_awaited_once()
        assert options == {
            "schema_name": "mrf",
            "import_date": "20260712",
            "dependency_bindings": None,
            "row_count": 100,
        }
        events.append(("handoff", "sealed"))
        return {"address_handoff": "synthetic"}

    monkeypatch.setattr(native, "handoff_entity_address_generation", handoff)
    projection = AsyncMock(wraps=entity_address_unified._materialize_geo_assurance)
    monkeypatch.setattr(entity_address_unified, "_materialize_geo_assurance", projection)
    assert await entity_address_unified.shutdown(ctx) == {"address_handoff": "synthetic"}
    assert projection.await_args.kwargs["record_candidate"] is False
    assert ctx["context"]["publish_validation"] == {"deferred": True, "status": "pending"}
    assert not any(kind in {"publish", "validate", "status"} for kind, _detail in events)


@pytest.mark.asyncio
@pytest.mark.parametrize("field", ["serving_only_refresh", "partial_support_patch_publish"])
async def test_protected_address_publication_requires_the_complete_isolated_family(monkeypatch, field):
    events = []
    _mock_shutdown_dependencies(monkeypatch, events)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_PROTECTED_PUBLICATION", "true")
    ctx = _shutdown_context(refresh_mode=entity_address_unified.ENTITY_ADDRESS_REFRESH_MODE_FULL)
    ctx["control_run_id"] = "synthetic_address"
    ctx["context"].update(test_mode=False, serving_only_refresh=False)
    ctx["context"][field] = True
    with pytest.raises(RuntimeError, match="complete isolated seven-table"):
        await entity_address_unified.shutdown(ctx)
    assert not events


@pytest.mark.asyncio
async def test_archive_coordinate_mismatches_are_informational_but_invalid_coordinates_fail(monkeypatch):
    """Archive coordinate mismatches are informational, while invalid or required missing coordinates fail."""
    from process import entity_address_publish_validation as publish_validation

    for name, val in (
        ("_is_location_primary_key_validated", True),
        ("_has_table", True),
        ("_address_alias_generation", 0),
    ):
        monkeypatch.setattr(entity_address_unified, name, AsyncMock(return_value=val))
    monkeypatch.setattr(publish_validation, "_count_residual_alias_rows", AsyncMock(return_value=0))
    stage_counts = AsyncMock(return_value=publish_validation.StageArchiveCounts(archive_coordinate_mismatch_rows=1233))
    monkeypatch.setattr(publish_validation, "_count_stage_and_archive_invariants", stage_counts)

    metrics = await entity_address_unified._validate_publish_integrity(
        "mrf", "entity_address_unified_stage_test", {}, test_mode=False
    )
    assert metrics["archive_coordinate_mismatch_rows"] == 1233
    assert metrics["invalid_coordinate_rows"] == 0

    stage_counts.return_value = publish_validation.StageArchiveCounts(
        archive_coordinate_mismatch_rows=1233, invalid_coordinate_rows=1
    )
    with pytest.raises(RuntimeError, match="1 staged rows have invalid latitude/longitude values"):
        await entity_address_unified._validate_publish_integrity(
            "mrf", "entity_address_unified_stage_test", {}, test_mode=False
        )

    stage_counts.return_value = publish_validation.StageArchiveCounts(
        archive_coordinate_mismatch_rows=1233, archive_missing_coordinate_rows=1
    )
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_REQUIRE_ARCHIVE_COORDINATES", "true")
    with pytest.raises(RuntimeError, match="1 staged rows reference archive addresses without coordinates"):
        await entity_address_unified._validate_publish_integrity(
            "mrf", "entity_address_unified_stage_test", {}, test_mode=False
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("test_mode", [False, True])
async def test_unverified_canonical_v9_blocks_publication_before_cutover(monkeypatch, test_mode):
    """Direct or non-V9 runs fail closed before cutover even in test mode or with deferred validation."""
    events: list[tuple[str, str]] = []
    _mock_shutdown_dependencies(monkeypatch, events)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_DEFER_PUBLISH_VALIDATION", "true")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_MIN_ROWS", "100")
    ctx = _shutdown_context(refresh_mode=entity_address_unified.ENTITY_ADDRESS_REFRESH_MODE_FULL)
    ctx["context"].update(test_mode=test_mode, canonical_v9_verified=False)
    expected_error = (
        "Refusing to publish test or row-limited entity-address-unified run into live schema"
        if test_mode
        else "requires chunked V9 canonical verification"
    )
    with pytest.raises(RuntimeError, match=expected_error):
        await entity_address_unified.shutdown(ctx)
    assert ("publish", "cutover") not in events


def test_entity_address_stage_classes_follow_target_schema_override():
    from process import entity_address_publish_validation as publish_validation

    stage_cls = publish_validation.stage_model_class(
        entity_address_unified.make_class,
        entity_address_unified.EntityAddressUnified,
        "targetschema1",
        "benchmark",
    )
    support_map = publish_validation.support_stage_classes_for_schema(
        entity_address_unified._support_stage_classes,
        entity_address_unified.EntityAddressUnified,
        "targetschema1",
        "benchmark",
    )
    assert stage_cls.__table__.schema == "benchmark"
    assert support_map
    assert all(cls.__table__.schema == "benchmark" for cls in support_map.values())


@pytest.mark.asyncio
async def test_entity_address_reused_bounded_stage_refuses_live_publish(monkeypatch):
    events: list[tuple[str, str]] = []
    _mock_shutdown_dependencies(monkeypatch, events)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_MIN_ROWS", "1")
    ctx = _shutdown_context(refresh_mode=entity_address_unified.ENTITY_ADDRESS_REFRESH_MODE_FULL)
    ctx["context"].update(test_mode=False, limit_per_source=None, reused_bounded_stage=True)
    with pytest.raises(
        RuntimeError,
        match="Refusing to publish test or row-limited entity-address-unified run into live schema",
    ):
        await entity_address_unified.shutdown(ctx)
    assert ("publish", "cutover") not in events


@pytest.mark.asyncio
async def test_entity_address_bounded_stage_comment_round_trip(monkeypatch):
    from process import entity_address_publish_validation as publish_validation

    recorded_statements: list[str] = []

    async def fake_stage_status(statement, **_params):
        recorded_statements.append(str(statement))
        return "COMMENT"

    monkeypatch.setattr(entity_address_unified.preparation_admission, "stage_status", fake_stage_status)
    monkeypatch.setattr(
        entity_address_unified.preparation_admission,
        "read_scalar",
        AsyncMock(side_effect=[publish_validation.BOUNDED_STAGE_COMMENT, None]),
    )
    await publish_validation.mark_stage_bounded(
        entity_address_unified.preparation_admission,
        "mrf",
        "entity_address_unified_stage_raw",
    )
    assert any(
        "COMMENT ON TABLE mrf.entity_address_unified_stage_raw" in sql
        and publish_validation.BOUNDED_STAGE_COMMENT in sql
        for sql in recorded_statements
    )
    assert (
        await publish_validation.is_stage_marked_bounded(
            entity_address_unified.preparation_admission,
            entity_address_unified.db,
            "mrf",
            "entity_address_unified_stage_raw",
        )
        is True
    )
    assert (
        await publish_validation.is_stage_marked_bounded(
            entity_address_unified.preparation_admission,
            entity_address_unified.db,
            "mrf",
            "entity_address_unified_stage_raw",
        )
        is False
    )
