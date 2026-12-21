# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for hybrid deterministic LIST (source_id) overlay partitioning."""

from __future__ import annotations

import asyncio
import importlib
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from process import provider_directory_address_overlay_cutover as overlay_cutover
from process import provider_directory_address_overlay_partitioning as part
from process import provider_directory_address_overlay_schema as overlay_schema

fhir = importlib.import_module("process.provider_directory_fhir")


def test_parse_list_partition_bound_handles_quotes_colons_commas_spaces_unicode():
    expr = "FOR VALUES IN ('src:a', 'src''b', 'src, c', 'src_café'::character varying(64))"
    assert part.parse_list_partition_bound(expr) == ("src:a", "src'b", "src, c", "src_café")


@pytest.mark.parametrize(
    "bad_expr",
    [
        "DEFAULT",
        "FOR VALUES FROM ('a') TO ('b')",
        "FOR VALUES IN ()",
        "FOR VALUES IN ('unterminated)",
        "FOR VALUES IN (123)",
    ],
)
def test_parse_list_partition_bound_rejects_invalid_expressions(bad_expr: str):
    with pytest.raises(ValueError):
        part.parse_list_partition_bound(bad_expr)


def test_overlay_partition_check_sql_single_and_multi_and_cap():
    assert part.overlay_partition_check_sql(["src'a"]) == "source_id IS NOT NULL AND source_id = 'src''a'"
    multi = part.overlay_partition_check_sql(["b", "a", "a"])
    assert multi == "source_id IS NOT NULL AND source_id IN ('a', 'b')"
    assert part.overlay_partition_check_sql([f"s_{idx:03d}" for idx in range(100)]).startswith(
        "source_id IS NOT NULL AND source_id IN ("
    )
    with pytest.raises(ValueError, match="overlay_partition_bound_exceeds_max"):
        part.overlay_partition_check_sql([f"s_{idx:03d}" for idx in range(101)])
    with pytest.raises(ValueError, match="overlay_partition_bound_empty"):
        part.overlay_partition_check_sql([])


def test_plan_initial_partition_assignments_elephants_and_sub_bucket_overflow():
    counts_by_source: dict[str, int] = {"elephant_big": 2_000_000, "zero_rows": 0}
    # Force > 100 small sources into one bucket by creating enough sources to overflow at least one bucket.
    # 12 * 100 = 1200; 1350 sources guarantees at least one bucket overflows 100 sources.
    for idx in range(1350):
        counts_by_source[f"small_{idx:04d}"] = 100
    specs = part.plan_initial_partition_assignments(counts_by_source, leaf_suffix="t01")
    elephants = [spec for spec in specs if spec.is_elephant]
    assert len(elephants) == 1
    assert elephants[0].bound_values == ("elephant_big",)
    assert elephants[0].leaf_name.startswith("pd_ovl_s_")
    all_bound_sources = [src for spec in specs for src in spec.bound_values]
    assert "zero_rows" not in all_bound_sources
    assert len(all_bound_sources) == 1351
    assert len(set(all_bound_sources)) == 1351
    assert all(1 <= len(spec.bound_values) <= part.OVERLAY_MAX_SOURCES_PER_LEAF for spec in specs)
    assert any("_s01_" in spec.leaf_name for spec in specs if not spec.is_elephant)


def test_assign_scoped_sources_to_slots_sticky_overflow_and_retirement():
    # Bucket 0 leaf already full at 100 sources -> new source in bucket 0 must overflow to a new sub-bucket leaf.
    bucket0_sources = [f"b0_{idx:03d}" for idx in range(2000) if part.overlay_hash_bucket(f"b0_{idx:03d}") == 0][:101]
    full_leaf = part.OverlayLivePartition(
        leaf_name="pd_ovl_b00_aaaaaaaa",
        bound_expr="FOR VALUES IN (...)",
        bound_values=tuple(bucket0_sources[:100]),
        relkind="r",
        relpersistence="p",
    )
    elephant_leaf = part.OverlayLivePartition(
        leaf_name="pd_ovl_s_111111111111_bbbbbbbb",
        bound_expr="FOR VALUES IN ('el_src')",
        bound_values=("el_src",),
        relkind="r",
        relpersistence="p",
    )
    new_b0_src = bucket0_sources[100]
    existing_b0_src = bucket0_sources[0]
    slots = part._assign_scoped_sources_to_slots(
        [full_leaf, elephant_leaf],
        scoped_sources=[existing_b0_src, new_b0_src, "el_src"],
        delta_counts_by_source={existing_b0_src: 5, new_b0_src: 7, "el_src": 0},
        retained_counts_by_source={},
        owner_run_id="run_test",
        fhir=fhir,
    )
    old_b0_slot = slots["old:pd_ovl_b00_aaaaaaaa"]
    assert existing_b0_src in old_b0_slot["delta_sources"]
    assert len(old_b0_slot["keep_sources"]) == 100
    assert new_b0_src not in old_b0_slot["keep_sources"]
    overflow_slot = slots["new_b:00"]
    assert overflow_slot["old_leaf"] is None
    assert overflow_slot["keep_sources"] == {new_b0_src}
    assert overflow_slot["chunk_idx"] == 1
    assert overflow_slot["slot_label"] == "b00_s01"
    retired_slot = slots["old:pd_ovl_s_111111111111_bbbbbbbb"]
    assert retired_slot["keep_sources"] == set()


def test_expected_post_swap_bounds_accounts_for_add_replace_and_retire():
    plan = part.OverlayPartitionSwapPlan(
        candidate_parent="provider_directory_address_overlay_stage_0123456789abcdef",
        expected_live_bounds=(
            ("leaf_old_a", ("src_a", "src_x")),
            ("leaf_old_b", ("src_b",)),
            ("leaf_untouched", ("src_u",)),
        ),
        slots=(
            part.OverlayPartitionSwapSlot(
                slot_label="b00",
                old_leaf="leaf_old_a",
                old_bound_values=("src_a", "src_x"),
                new_leaf="cand_a",
                new_bound_values=("src_a", "src_x"),
                final_leaf_name="leaf_new_a",
                detached_cleanup_name="detach_a",
            ),
            part.OverlayPartitionSwapSlot(
                slot_label="s_b",
                old_leaf="leaf_old_b",
                old_bound_values=("src_b",),
                new_leaf=None,
                new_bound_values=(),
                final_leaf_name=None,
                detached_cleanup_name="detach_b",
            ),
            part.OverlayPartitionSwapSlot(
                slot_label="b01",
                old_leaf=None,
                old_bound_values=(),
                new_leaf="cand_c",
                new_bound_values=("src_c",),
                final_leaf_name="leaf_new_c",
                detached_cleanup_name=None,
            ),
        ),
    )
    assert plan.candidate_relations == (
        "provider_directory_address_overlay_stage_0123456789abcdef",
        "cand_a",
        "cand_c",
    )
    assert plan.incumbent_leaves == ("leaf_old_a", "leaf_old_b")
    assert plan.detached_cleanup_names == ("detach_a", "detach_b")
    assert plan.expected_post_swap_bounds == (
        ("leaf_new_a", ("src_a", "src_x")),
        ("leaf_new_c", ("src_c",)),
        ("leaf_untouched", ("src_u",)),
    )


@pytest.mark.asyncio
async def test_lock_partition_swap_relations_nowait_uses_only_and_lock_order():
    executed_statements: list[str] = []

    async def exec_sql(sql: str) -> None:
        executed_statements.append(sql)

    plan = part.OverlayPartitionSwapPlan(
        candidate_parent="cand_parent",
        expected_live_bounds=(),
        slots=(
            part.OverlayPartitionSwapSlot("s1", "leaf_z", ("z",), "cand_z", ("z",), "final_z", "det_z"),
            part.OverlayPartitionSwapSlot("s2", "leaf_a", ("a",), "cand_a", ("a",), "final_a", "det_a"),
        ),
    )
    await part.lock_partition_swap_relations_nowait(exec_sql, fhir, "mrf", "provider_directory_address_overlay", plan)
    assert executed_statements == [
        'LOCK TABLE ONLY "mrf"."cand_parent" IN ACCESS EXCLUSIVE MODE NOWAIT;',
        'LOCK TABLE ONLY "mrf"."cand_z" IN ACCESS EXCLUSIVE MODE NOWAIT;',
        'LOCK TABLE ONLY "mrf"."cand_a" IN ACCESS EXCLUSIVE MODE NOWAIT;',
        'LOCK TABLE ONLY "mrf"."provider_directory_address_overlay" IN ACCESS EXCLUSIVE MODE NOWAIT;',
        'LOCK TABLE ONLY "mrf"."leaf_a" IN ACCESS EXCLUSIVE MODE NOWAIT;',
        'LOCK TABLE ONLY "mrf"."leaf_z" IN ACCESS EXCLUSIVE MODE NOWAIT;',
    ]


def test_retry_partition_swap_with_jitter_retries_55p03_and_succeeds(monkeypatch):
    """Verify 55P03 lock conflicts retry with jittered backoff until cutover succeeds."""
    attempts: list[int] = []
    monkeypatch.setattr(part.asyncio, "sleep", AsyncMock())

    class _LockErr(Exception):
        pgcode = "55P03"

    async def op() -> str:
        attempts.append(1)
        if len(attempts) < 3:
            raise _LockErr("could not obtain lock")
        return "ok"

    result = asyncio.run(
        part.retry_partition_swap_with_jitter(
            op,
            is_retryable=fhir._is_provider_directory_artifact_cutover_retryable,
            budget_seconds=5.0,
        )
    )
    assert result == "ok"
    assert len(attempts) == 3


@pytest.mark.asyncio
async def test_should_use_scoped_partition_swap_basic_guards(monkeypatch):
    """Verify scoped swap requires source IDs, matching alias generation, and relkind='p'."""
    from process import provider_directory_generic_source_artifacts as artifacts

    fake_fhir = SimpleNamespace(
        PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE="provider_directory_address_overlay",
        _provider_directory_relation_attribute=AsyncMock(return_value="p"),
    )
    monkeypatch.setattr(artifacts, "current", lambda _f: SimpleNamespace(recovery=None, replacement_scope=None))
    assert await part.should_use_scoped_partition_swap(
        fake_fhir, "mrf", source_ids=["src_a"], artifact_generation=3, alias_generation=3
    )
    assert not await part.should_use_scoped_partition_swap(
        fake_fhir, "mrf", source_ids=[], artifact_generation=3, alias_generation=3
    )
    assert not await part.should_use_scoped_partition_swap(
        fake_fhir, "mrf", source_ids=["src_a"], artifact_generation=2, alias_generation=3
    )
    fake_fhir._provider_directory_relation_attribute = AsyncMock(return_value="r")
    assert not await part.should_use_scoped_partition_swap(
        fake_fhir, "mrf", source_ids=["src_a"], artifact_generation=3, alias_generation=3
    )


@pytest.mark.asyncio
async def test_should_use_scoped_partition_swap_coupled_context_guards(monkeypatch):
    """Verify coupled ContextVars and admission scopes disable scoped partition swaps."""
    from process import provider_directory_cms_preparation as cms_prep
    from process import provider_directory_generic_source_artifacts as artifacts
    from process import provider_directory_generic_source_policy as source_policy
    from process import provider_directory_output_snapshot_custody as outputs
    from process import provider_directory_published_source_replacement as published_replacement

    fake_fhir = SimpleNamespace(
        PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE="provider_directory_address_overlay",
        _provider_directory_relation_attribute=AsyncMock(return_value="p"),
    )
    monkeypatch.setattr(artifacts, "current", lambda _f: SimpleNamespace(recovery=None, replacement_scope=None))
    active_vars: tuple[Any, ...] = (
        cms_prep._ACTIVE,
        source_policy._PUBLISHER,
        outputs._OUTPUT,
        published_replacement._ACTIVE,
    )
    for context_var in active_vars:
        reset_token = context_var.set(object())
        try:
            assert not await part.should_use_scoped_partition_swap(
                fake_fhir, "mrf", source_ids=["src_a"], artifact_generation=3, alias_generation=3
            )
        finally:
            context_var.reset(reset_token)
    for admission in (
        SimpleNamespace(recovery=object(), replacement_scope=None),
        SimpleNamespace(recovery=None, replacement_scope=object()),
    ):
        monkeypatch.setattr(artifacts, "current", lambda _f, current=admission: current)
        assert not await part.should_use_scoped_partition_swap(
            fake_fhir, "mrf", source_ids=["src_a"], artifact_generation=3, alias_generation=3
        )


def test_corroboration_select_sql_threads_source_filter():
    unscoped = overlay_schema.corroboration_select_sql(fhir, "mrf")
    scoped = overlay_schema.corroboration_select_sql(fhir, "mrf", scoped_sources=True)
    assert "{{OVERLAY_SOURCE_FILTER_SQL}}" not in unscoped
    assert "CAST(:source_ids AS varchar[])" not in unscoped
    assert "AND overlay.source_id = ANY(CAST(:source_ids AS varchar[]))" in scoped


@pytest.mark.asyncio
async def test_build_full_partitioned_overlay_stage_cleans_up_on_error(monkeypatch):
    dropped_refs: list[str] = []

    async def fake_drop(ref: str) -> None:
        dropped_refs.append(ref)

    monkeypatch.setattr(
        part,
        "_rehearse_and_attach_leaf",
        AsyncMock(side_effect=RuntimeError("boom")),
    )
    fake_fhir = SimpleNamespace(
        db=SimpleNamespace(status=AsyncMock()),
        _qt=lambda s, t: f'"{s}"."{t}"',
        _q=lambda ident: f'"{ident}"',
        _address_overlay_index_name=lambda tbl, sfx: f"{tbl}_{sfx}",
        _address_overlay_stage_table_name=lambda _run_id=None: "provider_directory_address_overlay_stage_leaf1",
        _provider_directory_address_overlay_columns=lambda: ("source_id",),
        _drop_address_overlay_stage_best_effort=fake_drop,
    )
    with pytest.raises((RuntimeError, ExceptionGroup)):
        await part.build_full_partitioned_overlay_stage(
            fake_fhir,
            "mrf",
            '"mrf"."src"',
            stage_table="pd_stage",
            options=part.FullPartitionStageOptions(counts_by_source={"s1": 10}, max_workers=1),
        )
    await asyncio.sleep(0)
    assert '"mrf"."pd_stage"' in dropped_refs
    assert not any(ref.startswith('"mrf"."pd_ovl_') for ref in dropped_refs)


@pytest.mark.asyncio
async def test_bundle_mark_promoted_cleans_up_partition_swap_stage(monkeypatch):
    cleanup_mock = AsyncMock(return_value={"removed": 1, "busy": 0})
    monkeypatch.setattr(part, "post_commit_partition_swap_cleanup", cleanup_mock)
    monkeypatch.setattr(fhir.db, "_transaction_binding", lambda: None, raising=False)
    plan = part.OverlayPartitionSwapPlan(
        candidate_parent="cand_parent",
        expected_live_bounds=(("old_leaf", ("s1",)),),
        slots=(
            part.OverlayPartitionSwapSlot("b00", "old_leaf", ("s1",), "cand_leaf", ("s1",), "new_leaf", "det_leaf"),
        ),
    )
    stage = fhir.ProviderDirectoryPreparedArtifactStage(
        schema="mrf",
        stage_table="cand_parent",
        target_relation=fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
        rename_stage_indexes=AsyncMock(),
        partition_swap_plan=plan,
    )
    bundle = fhir.ProviderDirectoryArtifactBundle(stages=[stage])
    promoted_count = await bundle.mark_promoted()
    assert promoted_count == 1
    assert bundle.promoted is True
    cleanup_mock.assert_awaited_once_with(fhir, "mrf", fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE, plan)


@pytest.mark.asyncio
async def test_unscoped_corroboration_fails_closed_with_scoped_overlay_swap_bundle(monkeypatch):
    plan = part.OverlayPartitionSwapPlan(
        candidate_parent="cand_parent",
        expected_live_bounds=(),
        slots=(),
    )
    stage = fhir.ProviderDirectoryPreparedArtifactStage(
        schema="mrf",
        stage_table="cand_parent",
        target_relation=fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
        rename_stage_indexes=AsyncMock(),
        partition_swap_plan=plan,
    )
    bundle = fhir.ProviderDirectoryArtifactBundle(stages=[stage])
    tok = fhir._PROVIDER_DIRECTORY_ARTIFACT_BUNDLE.set(bundle)
    try:
        monkeypatch.setattr(fhir, "_provider_directory_relation_attribute", AsyncMock(return_value="r"))
        monkeypatch.setattr(
            fhir, "_address_corroboration_network_metrics", AsyncMock(side_effect=AssertionError("must fail early"))
        )
        with pytest.raises(RuntimeError, match="unscoped_corroboration_incompatible_with_scoped_overlay_swap"):
            await fhir.publish_provider_directory_address_corroboration_table("mrf", source_ids=[])
    finally:
        fhir._PROVIDER_DIRECTORY_ARTIFACT_BUNDLE.reset(tok)


def test_overflow_packs_100_per_leaf_and_parses_s100():
    """201 and 350 new sources in one bucket pack into 3 and 4 leaves and parse s100+."""
    bucket0_sources = [f"ov_{idx:05d}" for idx in range(6000) if part.overlay_hash_bucket(f"ov_{idx:05d}") == 0][:350]
    slots_201 = part._assign_scoped_sources_to_slots(
        (),
        scoped_sources=bucket0_sources[:201],
        delta_counts_by_source={src: 1 for src in bucket0_sources[:201]},
        retained_counts_by_source={},
        owner_run_id="run_ov",
        fhir=fhir,
    )
    assert sorted(len(slot["keep_sources"]) for slot in slots_201.values()) == [1, 100, 100]
    slots_350 = part._assign_scoped_sources_to_slots(
        (),
        scoped_sources=bucket0_sources,
        delta_counts_by_source={src: 1 for src in bucket0_sources},
        retained_counts_by_source={},
        owner_run_id="run_ov",
        fhir=fhir,
    )
    assert sorted(len(slot["keep_sources"]) for slot in slots_350.values()) == [50, 100, 100, 100]
    assert part._extract_chunk_idx_from_leaf_name("pd_ovl_b00_s100_abcd1234") == 100
    assert part._extract_chunk_idx_from_leaf_name("pd_ovl_b00_s123_abcd1234") == 123


@pytest.mark.asyncio
async def test_drain_overlay_cleanup_reraises_cancelled_error():
    """Cancellation finishes draining cleanup then re-raises CancelledError."""
    from process import provider_directory_address_overlay_verify as overlay_verify

    cleanup_flags = [False]

    async def slow_cleanup() -> None:
        await asyncio.sleep(0.05)
        cleanup_flags[0] = True

    task = asyncio.create_task(overlay_verify.drain_overlay_cleanup(slow_cleanup()))
    await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert cleanup_flags[0] is True


@pytest.mark.asyncio
async def test_corroboration_initial_unscoped_and_bundle_subset_guard(monkeypatch):
    """Initial corroboration stays unscoped and scoped bundles reject broader or initial targets."""
    from process import provider_directory_address_overlay_cutover as overlay_cutover
    from process import provider_directory_address_overlay_schema as overlay_schema

    monkeypatch.setattr(overlay_schema, "has_overlay_member_column", AsyncMock(return_value=True))
    captured_calls: list[dict[str, bool]] = []

    def fake_select_sql(_schema, **options_by_name):
        captured_calls.append(options_by_name)
        return "SELECT 1"

    monkeypatch.setattr(fhir, "provider_directory_address_corroboration_select_sql", fake_select_sql)
    await overlay_cutover.resolve_corroboration_select_sql(fhir, "mrf", ["src_a"], target_kind=None)
    await overlay_cutover.resolve_corroboration_select_sql(fhir, "mrf", ["src_a"], target_kind="r")
    assert captured_calls == [
        {"has_member_record_ids": True},
        {"has_member_record_ids": True, "scoped_sources": True},
    ]
    plan = part.OverlayPartitionSwapPlan("cand_parent", (), (), scoped_sources=("src_a",))
    stage = fhir.ProviderDirectoryPreparedArtifactStage(
        schema="mrf",
        stage_table="cand_parent",
        target_relation=fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
        rename_stage_indexes=AsyncMock(),
        partition_swap_plan=plan,
    )
    bundle = fhir.ProviderDirectoryArtifactBundle(stages=[stage])
    tok = fhir._PROVIDER_DIRECTORY_ARTIFACT_BUNDLE.set(bundle)
    try:
        overlay_cutover.ensure_corroboration_compatible_with_bundle(fhir, ["src_a"], target_kind="r")
        with pytest.raises(RuntimeError, match="corroboration_scope_exceeds_scoped_overlay_swap"):
            overlay_cutover.ensure_corroboration_compatible_with_bundle(fhir, ["src_a", "src_b"], target_kind="r")
        with pytest.raises(RuntimeError, match="initial_corroboration_incompatible_with_scoped_overlay_swap"):
            overlay_cutover.ensure_corroboration_compatible_with_bundle(fhir, ["src_a"], target_kind=None)
    finally:
        fhir._PROVIDER_DIRECTORY_ARTIFACT_BUNDLE.reset(tok)


@pytest.mark.asyncio
async def test_reader_state_42501_tolerance_and_overlay_identity_flags(monkeypatch):
    """42501 on address_alias_artifact_state_v1 degrades cleanly without HTTP 503."""
    from sqlalchemy.exc import DBAPIError

    from api import provider_directory_overlay_identity as overlay_identity
    from api import provider_profile_snapshot as snapshot

    class _DeniedOrig(Exception):
        pgcode = "42501"

    class _FakeSession:
        def begin_nested(self):
            class _Ctx:
                async def __aenter__(self):
                    return None

                async def __aexit__(self, *_exc):
                    return False

            return _Ctx()

        async def execute(self, _stmt):
            raise DBAPIError("LOCK", {}, _DeniedOrig("permission denied"))

    availability_by_name = await snapshot.lock_optional_reader_relations(
        _FakeSession(), [("mrf", "address_alias_artifact_state_v1")]
    )
    assert availability_by_name == {"mrf.address_alias_artifact_state_v1": False}
    assert (
        await overlay_identity.read_address_overlay_serving_identity(
            execute_stmt=AsyncMock(side_effect=AssertionError("must not query")),
            schema_cache_key=lambda name: f'"mrf"."{name}"',
            overlay_artifact_name="provider_directory_address_overlay",
            overlay_state_available=False,
        )
        is None
    )


@pytest.mark.asyncio
async def test_rollback_refuses_unknown_revision_when_required(monkeypatch):
    """Automatic rollback forwards require_revision and refuses to overwrite live when unknown."""
    from contextlib import asynccontextmanager

    from process import provider_directory_address_overlay_verify as overlay_verify

    executed_statements: list[str] = []

    @asynccontextmanager
    async def noop_tx():
        yield

    async def fake_status(sql: str, **_params) -> None:
        executed_statements.append(sql)

    monkeypatch.setattr(fhir.db, "transaction", noop_tx)
    monkeypatch.setattr(fhir.db, "status", fake_status)
    monkeypatch.setattr(fhir, "_acquire_provider_directory_artifact_target_lock", AsyncMock())
    monkeypatch.setattr(fhir, "_lock_provider_directory_artifact_tables", AsyncMock())
    with pytest.raises(RuntimeError, match="address_overlay_rollback_refused_revision_unknown"):
        await overlay_verify.rollback_address_overlay_stage(
            fhir,
            "mrf",
            "pd_addr_overlay_rb_123",
            expected_publication_revision=None,
            require_revision=True,
        )
    assert not any("RENAME TO" in sql for sql in executed_statements)


@pytest.mark.asyncio
async def test_ensure_address_overlay_checks_exact_indexes_even_when_names_match(monkeypatch):
    """Partitioned roots always run exact 7-index validation even when 5 index names exist."""
    from process import provider_directory_address_overlay_schema as overlay_schema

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
        [
            "provider_directory_address_overlay_source_record_idx",
            "provider_directory_address_overlay_npi_idx",
            "provider_directory_address_overlay_address_key_idx",
            "provider_directory_address_overlay_source_idx",
            "provider_directory_address_overlay_phone_idx",
        ],
        "p",
        "LIST (source_id)",
        True,
    )
    fake_dir = SimpleNamespace(
        PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE="provider_directory_address_overlay",
        PROVIDER_DIRECTORY_ADDRESS_OVERLAY_INDEX_SUFFIXES=(
            "source_record_idx",
            "npi_idx",
            "address_key_idx",
            "source_idx",
            "phone_idx",
        ),
        _qt=lambda s, t: f'"{s}"."{t}"',
        _address_overlay_index_name=lambda tbl, sfx: f"{tbl}_{sfx}",
        address_overlay_coordinate_columns_sql=lambda _s: "",
        address_overlay_formatted_address_columns_sql=lambda _s: "",
        address_overlay_premise_key_column_sql=lambda _s: "",
        address_overlay_member_column_sql=lambda _s: "",
        db=SimpleNamespace(first=AsyncMock(return_value=catalog_row), status=AsyncMock()),
    )
    exact_check = AsyncMock(return_value=False)
    monkeypatch.setattr(part, "has_exact_partitioned_overlay_indexes", exact_check)
    with pytest.raises(RuntimeError, match="missing required indexes"):
        await overlay_schema.ensure_address_overlay_table(fake_dir, "mrf")
    exact_check.assert_awaited_once()


@pytest.mark.asyncio
async def test_drain_overlay_cleanup_stops_when_inner_task_cancelled():
    """An already-cancelled inner cleanup task exits drain_overlay_cleanup without hanging."""
    from process import provider_directory_address_overlay_verify as overlay_verify

    async def self_cancelling_cleanup() -> None:
        raise asyncio.CancelledError("inner cancelled")

    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(overlay_verify.drain_overlay_cleanup(self_cancelling_cleanup()), timeout=1.0)


@pytest.mark.asyncio
async def test_verify_collapsed_sample_falls_back_to_singletons(monkeypatch):
    """Singleton-only overlays verify sampled singleton rows instead of passing with zero rows."""
    from process import provider_directory_address_overlay_verify as overlay_verify

    monkeypatch.setattr(
        overlay_verify,
        "_run_parallel_first",
        AsyncMock(side_effect=[(0, 0, 0, 0), (5, 0, 0)]),
    )
    report = await overlay_verify.verify_collapsed_sample_against_rollback(fhir, '"mrf"."live"', '"mrf"."rb"')
    assert report["sampled_collapsed_groups"] == 0
    assert report["sampled_singleton_rows"] == 5
    monkeypatch.setattr(
        overlay_verify,
        "_run_parallel_first",
        AsyncMock(side_effect=[(0, 0, 0, 0), (5, 1, 0)]),
    )
    with pytest.raises(RuntimeError, match="address_overlay_post_swap_sample_mismatch"):
        await overlay_verify.verify_collapsed_sample_against_rollback(fhir, '"mrf"."live"', '"mrf"."rb"')


@pytest.mark.asyncio
async def test_drop_retired_overlay_post_commit_swallows_non_retryable_errors():
    """Post-commit drop logs and swallows statement timeouts so publish completion never fails."""
    from contextlib import asynccontextmanager

    from process import provider_directory_address_overlay_cutover as overlay_cutover

    @asynccontextmanager
    async def noop_tx():
        yield

    fake_fhir = SimpleNamespace(
        db=SimpleNamespace(
            transaction=noop_tx,
            status=AsyncMock(side_effect=RuntimeError("57014 statement timeout")),
        ),
        _qt=lambda schema, table: f'"{schema}"."{table}"',
    )
    await overlay_cutover.drop_retired_overlay_post_commit(fake_fhir, "mrf", "retired_stage")


def test_sibling_overlay_stage_table_name_preserves_owner_prefix(monkeypatch):
    """Sibling retirement names preserve the 12-hex owner token when build scope is empty."""
    from process import provider_directory_address_overlay_stage_ops as overlay_stage_ops

    token = fhir.overlay_keys._BUILD_SCOPE.set((None, None))
    try:
        stage_table = f"{fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_PREFIX}_a1b2c3d4e5f61234567890"
        sibling = overlay_stage_ops.sibling_overlay_stage_table_name(fhir, stage_table)
        assert sibling != stage_table
        assert fhir._is_address_overlay_stage_table_name(sibling)
        assert sibling.rsplit("_", 1)[-1].startswith("a1b2c3d4e5f6")
    finally:
        fhir.overlay_keys._BUILD_SCOPE.reset(token)


@pytest.mark.asyncio
async def test_install_prepared_stage_refuses_retirement_collision(monkeypatch):
    """Generated retirement or rollback collisions fail closed instead of dropping another table."""
    stage = fhir.ProviderDirectoryPreparedArtifactStage(
        schema="mrf",
        stage_table="stage_part",
        target_relation=fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
        rename_stage_indexes=AsyncMock(),
        retired_overlay_relation="provider_directory_address_overlay_stage_a1b2c3d4e5f60000000001",
    )
    monkeypatch.setattr(fhir, "_provider_directory_relation_attribute", AsyncMock(return_value="p"))
    monkeypatch.setattr(fhir.serving_recovery, "retain_overlay", AsyncMock())
    monkeypatch.setattr(fhir.db, "scalar", AsyncMock(return_value=True))
    status_mock = AsyncMock()
    monkeypatch.setattr(fhir.db, "status", status_mock)
    with pytest.raises(RuntimeError, match="overlay_retirement_destination_exists"):
        await fhir._install_provider_directory_prepared_stage(stage)
    status_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_bundle_promotion_retry_uses_jitter_with_unadmitted_profile_delta(monkeypatch):
    """Bundles carrying partition_swap_plan and unadmitted profile_delta use jittered retry."""
    from process import provider_directory_address_overlay_cutover as overlay_cutover

    plan = part.OverlayPartitionSwapPlan("cand_parent", (), ())
    stage = fhir.ProviderDirectoryPreparedArtifactStage(
        schema="mrf",
        stage_table="cand_parent",
        target_relation=fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
        rename_stage_indexes=AsyncMock(),
        partition_swap_plan=plan,
    )
    profile_delta: Any = object()
    promote_mock = AsyncMock()

    async def fake_retry(_fhir, operation):
        return await operation()

    retry_mock = AsyncMock(side_effect=fake_retry)
    monkeypatch.setattr(fhir, "_provider_directory_profile_capacity_admission", lambda: None)
    monkeypatch.setattr(fhir, "_promote_provider_directory_artifact_bundle", promote_mock)
    monkeypatch.setattr(overlay_cutover, "retry_promotion_if_swap", retry_mock)
    await fhir._retry_provider_directory_artifact_bundle_promotion((stage,), profile_delta=profile_delta)
    retry_mock.assert_awaited_once()
    promote_mock.assert_awaited_once_with((stage,), profile_delta=profile_delta)


@pytest.mark.asyncio
async def test_bundle_cleanup_skips_promoted_partition_swap_stage(monkeypatch):
    """Promoted bundles do not invoke stage removal on already-swapped partition stages."""
    plan = part.OverlayPartitionSwapPlan("cand_parent", (), ())
    stage = fhir.ProviderDirectoryPreparedArtifactStage(
        schema="mrf",
        stage_table="cand_parent",
        target_relation=fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
        rename_stage_indexes=AsyncMock(),
        partition_swap_plan=plan,
    )
    bundle = fhir.ProviderDirectoryArtifactBundle(stages=[stage], promoted=True)
    remove_mock = AsyncMock()
    monkeypatch.setattr(fhir, "_remove_provider_directory_artifact_stage", remove_mock)
    await bundle.cleanup()
    remove_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_corroboration_uses_locked_target_kind_observation(monkeypatch):
    """Corroboration re-checks target relkind inside the build guard and reuses that value."""
    from contextlib import asynccontextmanager

    from process import provider_directory_address_overlay_cutover as overlay_cutover
    from process import provider_directory_address_overlay_schema as overlay_schema

    @asynccontextmanager
    async def fake_guard(_schema, _relation):
        yield object()

    plan = part.OverlayPartitionSwapPlan("cand_parent", (), (), scoped_sources=("src_a",))
    stage = fhir.ProviderDirectoryPreparedArtifactStage(
        schema="mrf",
        stage_table="cand_parent",
        target_relation=fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
        rename_stage_indexes=AsyncMock(),
        partition_swap_plan=plan,
    )
    bundle = fhir.ProviderDirectoryArtifactBundle(stages=[stage])
    tok = fhir._PROVIDER_DIRECTORY_ARTIFACT_BUNDLE.set(bundle)
    try:
        monkeypatch.setattr(fhir, "_provider_directory_relation_attribute", AsyncMock(side_effect=["r", None]))
        monkeypatch.setattr(fhir, "_address_corroboration_network_metrics", AsyncMock(return_value={}))
        monkeypatch.setattr(fhir, "_provider_directory_artifact_build_guard", fake_guard)
        monkeypatch.setattr(fhir, "_capture_address_corroboration_fence", AsyncMock(return_value=object()))
        monkeypatch.setattr(overlay_schema, "has_overlay_member_column", AsyncMock(return_value=True))
        with pytest.raises(RuntimeError, match="initial_corroboration_incompatible_with_scoped_overlay_swap"):
            await fhir.publish_provider_directory_address_corroboration_table("mrf", source_ids=["src_a"])
        monkeypatch.setattr(fhir, "_provider_directory_relation_attribute", AsyncMock(side_effect=["r", "r"]))
        monkeypatch.setattr(fhir, "_stage_table_name", lambda: "corr_stage")
        populate_mock = AsyncMock(return_value=0)
        monkeypatch.setattr(fhir, "_populate_address_corroboration_stage", populate_mock)
        monkeypatch.setattr(fhir, "_create_provider_directory_address_corroboration_indexes", AsyncMock())
        monkeypatch.setattr(fhir.db, "status", AsyncMock())
        monkeypatch.setattr(fhir.db, "scalar", AsyncMock(return_value=1))
        monkeypatch.setattr(fhir, "_prepared_address_corroboration_result", AsyncMock(return_value="ok"))
        monkeypatch.setattr(
            overlay_cutover,
            "resolve_corroboration_select_sql",
            AsyncMock(return_value="SELECT 1"),
        )
        assert (
            await fhir.publish_provider_directory_address_corroboration_table(
                "mrf", source_ids=["src_a"], defer_cutover=True
            )
            == "ok"
        )
        assert populate_mock.await_args is not None
        assert populate_mock.await_args.kwargs["target_kind"] == "r"
    finally:
        fhir._PROVIDER_DIRECTORY_ARTIFACT_BUNDLE.reset(tok)


@pytest.mark.asyncio
async def test_partition_conversion_cleanup_is_collision_safe(monkeypatch):
    """Collision-safe guards skip dropping part_stage when build failed before creation, and drop on later error."""
    from contextlib import asynccontextmanager

    from process import provider_directory_address_overlay_cutover as overlay_cutover
    from process import provider_directory_address_overlay_rekey as overlay_rekey
    from process import provider_directory_address_overlay_stage_ops as overlay_stage_ops
    from process import provider_directory_address_overlay_verify as overlay_verify
    from process import provider_directory_cms_preparation as cms_prep

    @asynccontextmanager
    async def noop_tx(_fhir):
        yield

    dropped_refs: list[str] = []

    async def fake_drop(_fhir, ref: str) -> None:
        dropped_refs.append(ref)
        if ref == '"mrf"."heap_stage"':
            raise RuntimeError("heap drop failed")

    fake_fhir = SimpleNamespace(
        PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE="provider_directory_address_overlay",
        _provider_directory_relation_attribute=AsyncMock(return_value="p"),
        _address_overlay_stage_table_name=lambda _owner=None: "part_stage",
        _qt=lambda schema, table: f'"{schema}"."{table}"',
    )
    monkeypatch.setattr(overlay_stage_ops, "drain_overlay_stage_drop_on_cancel", fake_drop)
    monkeypatch.setattr(
        part, "build_full_partitioned_overlay_stage", AsyncMock(side_effect=RuntimeError("pre-create failure"))
    )
    with pytest.raises(RuntimeError, match="pre-create failure"):
        await overlay_cutover._convert_heap_stage_if_partitioned(
            fake_fhir, "mrf", "heap_stage", '"mrf"."heap_stage"', "run_1"
        )
    assert dropped_refs == []
    with pytest.raises(RuntimeError, match="pre-create failure"):
        await overlay_rekey._maybe_partition_heap_stage(
            fake_fhir, "mrf", "heap_stage", '"mrf"."heap_stage"', owner_run_id="run_1"
        )
    assert dropped_refs == []

    monkeypatch.setattr(part, "build_full_partitioned_overlay_stage", AsyncMock(return_value=()))
    monkeypatch.setattr(overlay_verify, "preserve_overlay_stage_grants", AsyncMock())
    monkeypatch.setattr(cms_prep, "active_nonprofile_sql_transaction", noop_tx)
    monkeypatch.setattr(cms_prep, "capture_nonprofile_stage", AsyncMock())
    with pytest.raises(RuntimeError, match="heap drop failed"):
        await overlay_cutover._convert_heap_stage_if_partitioned(
            fake_fhir, "mrf", "heap_stage", '"mrf"."heap_stage"', "run_1"
        )
    assert dropped_refs == ['"mrf"."heap_stage"', '"mrf"."part_stage"']
    dropped_refs.clear()
    with pytest.raises(RuntimeError, match="heap drop failed"):
        await overlay_rekey._maybe_partition_heap_stage(
            fake_fhir, "mrf", "heap_stage", '"mrf"."heap_stage"', owner_run_id="run_1"
        )
    assert dropped_refs == ['"mrf"."heap_stage"', '"mrf"."part_stage"']


@pytest.mark.asyncio
async def test_run_cutover_with_cleanup_cleans_candidates_on_cancel(monkeypatch):
    """Cancellation before promotion completes cleans up unpromoted swap candidates."""
    from process import provider_directory_address_overlay_cutover as overlay_cutover

    cleanup_mock = AsyncMock()
    monkeypatch.setattr(overlay_cutover, "cleanup_stage_candidates", cleanup_mock)
    plan = part.OverlayPartitionSwapPlan("cand_parent", (), ())
    fake_fhir = SimpleNamespace(
        PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE="provider_directory_address_overlay",
        _qt=lambda schema, table: f'"{schema}"."{table}"',
        _prepare_provider_directory_artifact_stage=AsyncMock(),
        _retry_provider_directory_artifact_promotion=AsyncMock(side_effect=asyncio.CancelledError()),
        _assert_provider_directory_logged_relation=AsyncMock(),
    )
    with pytest.raises(asyncio.CancelledError):
        await overlay_cutover.run_cutover_with_cleanup(
            fake_fhir,
            "mrf",
            "cand_parent",
            "provider_directory_address_overlay",
            AsyncMock(),
            partition_swap_plan=plan,
        )
    cleanup_mock.assert_awaited_once_with(fake_fhir, "mrf", plan)


@pytest.mark.asyncio
async def test_deferred_corroboration_retires_and_drops_post_commit(monkeypatch):
    """Deferred corroboration rotates incumbent indexes in cutover and drops retired storage post-commit."""
    from process import provider_directory_address_overlay_cutover as overlay_cutover
    from process import provider_directory_published_source_replacement as replacement

    statements: list[str] = []

    async def fake_status(sql: str, **_params) -> None:
        statements.append(sql)

    monkeypatch.setattr(fhir, "_prepare_provider_directory_artifact_stage", AsyncMock())
    monkeypatch.setattr(fhir, "_provider_directory_relation_attribute", AsyncMock(return_value="r"))
    monkeypatch.setattr(fhir.serving_recovery, "retain_overlay", AsyncMock())
    monkeypatch.setattr(fhir.db, "scalar", AsyncMock(return_value=False))
    monkeypatch.setattr(fhir.db, "status", fake_status)
    monkeypatch.setattr(replacement, "require_retained_output", AsyncMock())
    monkeypatch.setattr(fhir, "_assert_provider_directory_logged_relation", AsyncMock())
    monkeypatch.setattr(fhir.db, "_transaction_binding", lambda: None, raising=False)
    _metrics, stage = await fhir._prepared_address_corroboration_result(
        "mrf", "corr_stage_1", {"published": True}, fhir.ProviderDirectoryArtifactBuildFence()
    )
    retired_name = stage.retired_overlay_relation
    assert retired_name is not None and fhir._is_address_overlay_stage_table_name(retired_name)
    await fhir._install_provider_directory_prepared_stage(stage)
    await fhir._finish_provider_directory_prepared_stage(stage)
    expected_rotated_index = fhir._address_corroboration_index_name(
        retired_name, fhir.PROVIDER_DIRECTORY_ADDRESS_CORROBORATION_INDEXES[0]
    )
    assert any("ALTER INDEX IF EXISTS" in sql and expected_rotated_index in sql for sql in statements)
    assert not any("DROP TABLE" in sql for sql in statements)
    drop_mock = AsyncMock()
    monkeypatch.setattr(overlay_cutover, "drop_retired_overlay_post_commit", drop_mock)
    bundle = fhir.ProviderDirectoryArtifactBundle(stages=[stage])
    await bundle.mark_promoted()
    drop_mock.assert_awaited_once_with(fhir, "mrf", retired_name)


@pytest.mark.asyncio
async def test_mixed_bundle_finalizes_profile_delta_scratch_before_overlay_lock(monkeypatch):
    """Mixed bundles drop Profile delta scratch before acquiring exclusive live overlay locks."""
    from process import provider_directory_address_overlay_cutover as overlay_cutover

    events: list[str] = []

    async def fake_apply(*_args, **_kwargs):
        events.append("apply_delta")
        return object()

    async def fake_finalize(*_args, **_kwargs):
        events.append("finalize_scratch")

    async def fake_lock(*_args, **_kwargs):
        events.append("lock_live")

    monkeypatch.setattr(fhir, "_verify_active_profile_selection_at_cutover", AsyncMock())
    monkeypatch.setattr(fhir, "_resolve_provider_directory_profile_delta_replay", AsyncMock(return_value=False))
    monkeypatch.setattr(fhir.serving_recovery, "before_overlay", AsyncMock())
    monkeypatch.setattr(fhir, "_assert_provider_directory_profile_delta_identity", AsyncMock())
    monkeypatch.setattr(fhir, "_apply_provider_directory_profile_delta_rows", fake_apply)
    monkeypatch.setattr(fhir, "_finalize_provider_directory_profile_delta_scratch", fake_finalize)
    monkeypatch.setattr(fhir.profile_initial, "prepare_cutover", AsyncMock(return_value=None))
    monkeypatch.setattr(fhir.profile_initial, "arm_cutover", AsyncMock())
    monkeypatch.setattr(overlay_cutover, "lock_bundle_live_and_swap_relations", fake_lock)
    monkeypatch.setattr(fhir, "_observe_provider_directory_artifact_promotion_revisions", AsyncMock())
    monkeypatch.setattr(fhir, "_swap_profile_artifact_bundle", AsyncMock(return_value=None))
    monkeypatch.setattr(fhir, "_finish_provider_directory_artifact_delta_cutover", AsyncMock(return_value=None))
    publication = SimpleNamespace(lock_candidates=AsyncMock(), promotion_identities=(), before_swaps=None)
    delta_stub: Any = SimpleNamespace(schema="mrf")
    await fhir._apply_locked_provider_directory_artifact_bundle(
        (), "mrf", (), delta_stub, None, publication=publication
    )
    assert events.index("finalize_scratch") < events.index("lock_live")


@pytest.mark.asyncio
async def test_promotion_identity_matching_ignores_legacy_old_when_retired_name_set(monkeypatch):
    """Lost-ack matching only checks stage absence when promotion used retired_overlay_relation."""
    from process import provider_directory_address_overlay_cutover as overlay_cutover
    from process import provider_directory_artifact_bundle_preparation as bundle_prep

    captured_sqls: list[str] = []

    async def is_stage_absent(sql: str, **_params) -> bool:
        captured_sqls.append(sql)
        return True

    stage = fhir.ProviderDirectoryPreparedArtifactStage(
        schema="mrf",
        stage_table="stage_new",
        target_relation=fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
        rename_stage_indexes=AsyncMock(),
        retired_overlay_relation="stage_old_gen",
    )
    identity = SimpleNamespace(stage=stage, publication_revision=(7, "rev"))
    monkeypatch.setattr(bundle_prep, "artifact_publication", AsyncMock(return_value=(True, (7, "rev"))))
    fake_fhir = SimpleNamespace(
        PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE="provider_directory_address_overlay",
        _lock_provider_directory_artifact_live_tables=AsyncMock(),
        _provider_directory_relation_attribute=AsyncMock(side_effect=["p", "r"]),
        _qt=lambda schema, table: f'"{schema}"."{table}"',
        db=SimpleNamespace(scalar=is_stage_absent),
    )
    assert await overlay_cutover._is_promotion_identity_matching(fake_fhir, identity) is True
    assert captured_sqls == ["SELECT to_regclass(:stage) IS NULL"]


@pytest.mark.asyncio
async def test_drop_removed_stage_delegates_to_cleanup_stage_candidates(monkeypatch):
    """drop_removed_stage uses cleanup_stage_candidates so attached leaves stay protected."""
    from process import provider_directory_address_overlay_cutover as overlay_cutover

    cleanup_mock = AsyncMock()
    monkeypatch.setattr(overlay_cutover, "cleanup_stage_candidates", cleanup_mock)
    plan = part.OverlayPartitionSwapPlan("cand_parent", (), ())
    stage = SimpleNamespace(schema="mrf", partition_swap_plan=plan)
    await overlay_cutover.drop_removed_stage(fhir, stage)
    cleanup_mock.assert_awaited_once_with(fhir, "mrf", plan)


@pytest.mark.asyncio
async def test_compact_rekey_precreate_safe_and_migration_rechecks_guard(monkeypatch):
    """Pre-create CTAS failure skips stage drop, and migration re-checks relkind inside the guard."""
    from contextlib import asynccontextmanager

    from process import provider_directory_address_overlay_rekey as overlay_rekey
    from process import provider_directory_address_overlay_verify as overlay_verify

    @asynccontextmanager
    async def fake_guard(_schema, _table):
        yield fhir.ProviderDirectoryArtifactBuildFence()

    drop_mock = AsyncMock()
    monkeypatch.setattr(overlay_rekey, "_create_rekey_stage_ctas", AsyncMock(side_effect=RuntimeError("ctas boom")))
    monkeypatch.setattr(overlay_verify, "drain_overlay_cleanup", drop_mock)
    fake_fhir = SimpleNamespace(
        PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE="provider_directory_address_overlay",
        ADDRESS_OVERLAY_COMPONENTS=("organization",),
        overlay_keys=SimpleNamespace(_BUILD_SCOPE=SimpleNamespace(get=lambda: (None, None))),
        _schema=lambda: "mrf",
        _qt=lambda schema, table: f'"{schema}"."{table}"',
        _is_table_present=AsyncMock(return_value=True),
        _has_address_canon_functions=AsyncMock(return_value=True),
        _ensure_provider_directory_address_overlay_table=AsyncMock(),
        _provider_directory_artifact_build_guard=fake_guard,
        _address_alias_generation=AsyncMock(return_value=1),
        _address_overlay_stage_table_name=lambda _owner=None: "stage_precreate",
        _cleanup_orphan_address_overlay_stages=AsyncMock(return_value={}),
        _drop_address_overlay_stage_best_effort=AsyncMock(),
        _provider_directory_relation_attribute=AsyncMock(side_effect=["r", "r", "p"]),
    )
    baseline = SimpleNamespace(has_existing_members=True, null_address_key_count=0)
    monkeypatch.setattr(
        overlay_rekey,
        "_prepare_compact_baseline",
        AsyncMock(return_value=(1, baseline, {}, 0.1)),
    )
    monkeypatch.setattr(overlay_verify, "capture_overlay_integrity_baseline", AsyncMock(return_value=baseline))
    with pytest.raises(RuntimeError, match="ctas boom"):
        await overlay_rekey.compact_provider_directory_address_overlay(fake_fhir, "mrf", run_id="r1")
    drop_mock.assert_not_awaited()
    monkeypatch.setattr(overlay_rekey, "_build_rekey_stage_rows", AsyncMock(side_effect=RuntimeError("rekey boom")))
    with pytest.raises(RuntimeError, match="rekey boom"):
        await overlay_rekey.rekey_provider_directory_address_overlay(fake_fhir, "mrf", run_id="r1")
    drop_mock.assert_not_awaited()
    prepare_mock = AsyncMock(side_effect=AssertionError("must skip inside guard"))
    monkeypatch.setattr(overlay_rekey, "_prepare_compact_baseline", prepare_mock)
    outcome = await overlay_rekey.partition_provider_directory_address_overlay(fake_fhir, "mrf", run_id="r1")
    assert outcome["skipped"] is True and outcome["reason"] == "already_partitioned"
    prepare_mock.assert_not_awaited()


def test_address_overlay_publish_result_preserves_estimate_provenance():
    """Scoped swap publish metrics retain swap_stage_rows and estimated_untouched_rows."""
    metrics = fhir._address_overlay_publish_result(
        {
            "stage_rows": 120,
            "swap_stage_rows": 20,
            "estimated_untouched_rows": 100,
            "inserted": 20,
            "inserted_by_component": {},
            "duplicates_removed": 0,
            "copied_existing": 0,
        },
        source_ids=["src_a"],
        target_ref='"mrf"."provider_directory_address_overlay"',
    )
    assert metrics["rows"] == 120
    assert metrics["swap_stage_rows"] == 20
    assert metrics["estimated_untouched_rows"] == 100


@pytest.mark.asyncio
async def test_prepared_stage_relations_and_retained_output_respect_retired_name(monkeypatch):
    """Pre-locking and retained-output checks honor retired_overlay_relation over legacy _old."""
    from process import provider_directory_published_source_replacement as replacement

    stage = fhir.ProviderDirectoryPreparedArtifactStage(
        schema="mrf",
        stage_table="stage_new",
        target_relation=fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
        rename_stage_indexes=AsyncMock(),
        retired_overlay_relation="stage_retired_abc",
    )
    assert fhir._provider_directory_prepared_stage_relations(stage) == (
        "stage_new",
        fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
        "stage_retired_abc",
    )
    monkeypatch.setattr(replacement, "selected", lambda _d, _f: None)
    captured_params_list: list[dict[str, str]] = []

    async def is_retired_present(_sql: str, **params) -> bool:
        captured_params_list.append(params)
        return True

    fake_dir = SimpleNamespace(
        ProviderDirectoryArtifactBuildStale=fhir.ProviderDirectoryArtifactBuildStale,
        db=SimpleNamespace(scalar=is_retired_present),
        _unscoped_qt=lambda schema, table: f'"{schema}"."{table}"',
    )
    active_var: Any = replacement._ACTIVE
    scope_token = active_var.set(SimpleNamespace(fence=object(), schema="mrf"))
    try:
        with pytest.raises(RuntimeError, match="retained_output_required"):
            await replacement.require_retained_output(fake_dir, stage)
    finally:
        active_var.reset(scope_token)
    assert captured_params_list == [{"old": '"mrf"."stage_retired_abc"'}]


@pytest.mark.asyncio
async def test_build_rekey_stage_rows_cleans_up_on_batch_scope_exit_failure(monkeypatch):
    """Context-exit failure after CTAS still drains cleanup of the created rekey stage."""
    from contextlib import asynccontextmanager

    from process import provider_directory_address_overlay_rekey as overlay_rekey
    from process import provider_directory_address_overlay_verify as overlay_verify

    overlay_batch = overlay_rekey.overlay_batch

    @asynccontextmanager
    async def noop_archive(_fhir, _schema):
        yield

    @asynccontextmanager
    async def failing_exit_batch(*_args):
        try:
            yield None
        finally:
            raise RuntimeError("batch exit failed")

    drop_mock = AsyncMock()
    monkeypatch.setattr(overlay_batch, "archive_scope", noop_archive)
    monkeypatch.setattr(overlay_rekey, "_rekey_batch_scope", failing_exit_batch)
    monkeypatch.setattr(overlay_rekey, "rekey_stage_create_sql", lambda *_a, **_k: "CREATE TABLE ...")
    monkeypatch.setattr(overlay_rekey, "_create_rekey_stage_ctas", AsyncMock(return_value=1))
    monkeypatch.setattr(overlay_rekey.overlay_archive, "archive_missing", AsyncMock(return_value={}))
    monkeypatch.setattr(overlay_verify, "drain_overlay_cleanup", drop_mock)
    fake_fhir = SimpleNamespace(
        overlay_keys=SimpleNamespace(report_step=AsyncMock()),
        _normalize_address_overlay_stage_countries=AsyncMock(return_value=0),
        _materialize_address_overlay_aliases=AsyncMock(return_value={}),
        _hydrate_address_overlay_stage_from_archive=AsyncMock(return_value={}),
        _drop_address_overlay_stage_best_effort=AsyncMock(),
    )
    with pytest.raises(RuntimeError, match="batch exit failed"):
        await overlay_rekey._build_rekey_stage_rows(
            fake_fhir,
            "mrf",
            '"mrf"."stage_rekey"',
            '"mrf"."target"',
            has_existing_members=True,
            run_id="r1",
            cancel_check=None,
        )
    drop_mock.assert_awaited_once()


async def _cancel_during_parent_drop(coro: Any, parent_started: asyncio.Event, allow_finish: asyncio.Event) -> None:
    task = asyncio.create_task(coro)
    await parent_started.wait()
    task.cancel()
    await asyncio.sleep(0)
    allow_finish.set()
    with pytest.raises(asyncio.CancelledError):
        await task


def _cleanup_cancel_cases(fake_fhir: Any) -> tuple[tuple[Any, list[str]], ...]:
    from process import provider_directory_address_overlay_cutover as overlay_cutover

    swap_plan = SimpleNamespace(candidate_parent="cand_parent", candidate_relations=("cand_parent", "leaf_1"))
    full_opts = part.FullPartitionStageOptions(counts_by_source={"s1": 10}, max_workers=1)
    return (
        (
            lambda: part.build_full_partitioned_overlay_stage(
                fake_fhir, "mrf", '"mrf"."src"', stage_table="full_parent", options=full_opts
            ),
            ['"mrf"."full_parent"', "leaf_1"],
        ),
        (
            lambda: part._cleanup_scoped_build_artifacts(
                fake_fhir,
                "mrf",
                "cand_parent",
                ["leaf_1"],
                '"mrf"."delta_stage"',
                is_candidate_created=True,
                is_delta_created=True,
            ),
            ['"mrf"."cand_parent"', "leaf_1", '"mrf"."delta_stage"'],
        ),
        (
            lambda: overlay_cutover.cleanup_stage_candidates(fake_fhir, "mrf", swap_plan),
            ['"mrf"."cand_parent"', "leaf_1"],
        ),
    )


@pytest.mark.asyncio
async def test_cleanup_sequences_defer_cancellation_until_all_owned_relations_drop(monkeypatch):
    dropped_items: list[str] = []
    parent_started = asyncio.Event()
    allow_finish = asyncio.Event()

    async def fake_drop_parent(ref: str) -> None:
        parent_started.set()
        await allow_finish.wait()
        dropped_items.append(ref)

    async def fake_drop_leaf(_fhir: Any, _schema: str, leaf_name: str) -> str:
        dropped_items.append(leaf_name)
        return "removed"

    async def fail_after_leaf(*args: Any) -> None:
        args[7].append("leaf_1")
        raise RuntimeError("leaf failure")

    fake_fhir = SimpleNamespace(
        db=SimpleNamespace(status=AsyncMock()),
        _qt=lambda schema, table: f'"{schema}"."{table}"',
        _q=lambda ident: f'"{ident}"',
        _address_overlay_index_name=lambda tbl, sfx: f"{tbl}_{sfx}",
        _provider_directory_address_overlay_columns=lambda: ("source_id",),
        _drop_address_overlay_stage_best_effort=fake_drop_parent,
    )
    monkeypatch.setattr(part, "_drop_unattached_candidate_leaf", fake_drop_leaf)
    monkeypatch.setattr(part, "_build_all_full_leaves", fail_after_leaf)
    for coro_factory, expected_items in _cleanup_cancel_cases(fake_fhir):
        dropped_items.clear()
        parent_started.clear()
        allow_finish.clear()
        await _cancel_during_parent_drop(coro_factory(), parent_started, allow_finish)
        assert dropped_items == expected_items


def test_partition_swap_cutover_timeout_scales_and_preserves_non_swap():
    non_swap_stage = SimpleNamespace(partition_swap_plan=None)
    assert overlay_cutover.partition_swap_cutover_timeout_seconds([non_swap_stage], 2.0) == 2.0
    assert overlay_cutover.partition_swap_cutover_timeout_seconds([], 2.0) == 2.0

    def _swap_stage(slot_count: int):
        slots = tuple(
            part.OverlayPartitionSwapSlot(f"b{i:02d}", f"o{i}", (f"s{i}",), f"n{i}", (f"s{i}",), f"f{i}", f"d{i}")
            for i in range(slot_count)
        )
        return SimpleNamespace(partition_swap_plan=part.OverlayPartitionSwapPlan("cand", (), slots))

    assert overlay_cutover.partition_swap_cutover_timeout_seconds([_swap_stage(1)], 2.0) == 3.5
    assert overlay_cutover.partition_swap_cutover_timeout_seconds([_swap_stage(3)], 2.0) == 6.5
    assert overlay_cutover.partition_swap_cutover_timeout_seconds([_swap_stage(20)], 2.0) == 15.0


def test_bundle_context_and_tighten_timeout_scale_for_partition_swap():
    plain_stage = fhir.ProviderDirectoryPreparedArtifactStage(
        schema="mrf",
        stage_table="stage_plain",
        target_relation="target_plain",
        rename_stage_indexes=AsyncMock(),
    )
    _, _, plain_lock, plain_stmt = fhir._provider_directory_artifact_bundle_context((plain_stage,), None)
    assert (plain_lock, plain_stmt) == ("500ms", "1000ms")

    slots = tuple(
        part.OverlayPartitionSwapSlot(f"b{i:02d}", f"o{i}", (f"s{i}",), f"n{i}", (f"s{i}",), f"f{i}", f"d{i}")
        for i in range(3)
    )
    swap_plan = part.OverlayPartitionSwapPlan("cand_parent", (), slots, leaves_pre_detached=True)
    swap_stage = fhir.ProviderDirectoryPreparedArtifactStage(
        schema="mrf",
        stage_table="cand_parent",
        target_relation=fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
        rename_stage_indexes=AsyncMock(),
        partition_swap_plan=swap_plan,
    )
    _, _, swap_lock, swap_stmt = fhir._provider_directory_artifact_bundle_context((swap_stage,), None)
    assert (swap_lock, swap_stmt) == ("500ms", part.OVERLAY_SWAP_CUTOVER_STATEMENT_TIMEOUT)


@pytest.mark.asyncio
async def test_tighten_cutover_timeout_keeps_scaled_partition_swap_budget():
    slots = tuple(
        part.OverlayPartitionSwapSlot(f"b{i:02d}", f"o{i}", (f"s{i}",), f"n{i}", (f"s{i}",), f"f{i}", f"d{i}")
        for i in range(3)
    )
    swap_plan = part.OverlayPartitionSwapPlan("cand_parent", (), slots, leaves_pre_detached=True)
    swap_stage = fhir.ProviderDirectoryPreparedArtifactStage(
        schema="mrf",
        stage_table="cand_parent",
        target_relation=fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
        rename_stage_indexes=AsyncMock(),
        partition_swap_plan=swap_plan,
    )
    loop = asyncio.get_running_loop()
    async with asyncio.timeout(30.0) as cutover_timeout:
        fhir._tighten_provider_directory_artifact_cutover_timeout(cutover_timeout, None, stages=(swap_stage,))
        deadline = cutover_timeout.when()
        assert deadline is not None
        remaining = deadline - loop.time()
        assert 5.5 <= remaining <= 7.0


@pytest.mark.asyncio
async def test_install_swap_skips_candidate_detach_when_pre_detached(monkeypatch):
    def _make_fake_fhir(statements: list[str]):
        async def fake_status(sql: str, **_kwargs: Any) -> str:
            statements.append(sql)
            return "OK"

        return SimpleNamespace(
            db=SimpleNamespace(status=fake_status),
            _qt=lambda s, t: f'"{s}"."{t}"',
            _q=lambda ident: f'"{ident}"',
            ProviderDirectoryArtifactBuildStale=RuntimeError,
        )

    pre_bound = (part.OverlayLivePartition("old_leaf", "FOR VALUES IN ('s1')", ("s1",), "r", "p"),)
    post_bound = (part.OverlayLivePartition("new_leaf", "FOR VALUES IN ('s1')", ("s1",), "r", "p"),)
    for pre_detached in (True, False):
        statements: list[str] = []
        catalog_calls = [pre_bound, post_bound]
        monkeypatch.setattr(
            part, "read_live_overlay_partition_catalog", AsyncMock(side_effect=lambda *_args: catalog_calls.pop(0))
        )
        monkeypatch.setattr(part, "has_exact_partitioned_overlay_indexes", AsyncMock(return_value=True))
        plan = part.OverlayPartitionSwapPlan(
            "cand_parent",
            (("old_leaf", ("s1",)),),
            (part.OverlayPartitionSwapSlot("b00", "old_leaf", ("s1",), "cand_leaf", ("s1",), "new_leaf", "det_leaf"),),
            leaves_pre_detached=pre_detached,
        )
        stage = SimpleNamespace(
            schema="mrf", target_relation="provider_directory_address_overlay", partition_swap_plan=plan
        )
        await part.install_partition_swap_stage(_make_fake_fhir(statements), stage)
        cand_detaches = [stmt for stmt in statements if 'ALTER TABLE "mrf"."cand_parent" DETACH PARTITION' in stmt]
        assert len(cand_detaches) == (0 if pre_detached else 1)


@pytest.mark.asyncio
async def test_post_commit_cleanup_runs_analyze_only(monkeypatch):
    statements: list[str] = []

    async def fake_status(sql: str, **_kwargs: Any) -> str:
        statements.append(sql)
        return "OK"

    monkeypatch.setattr(part, "reset_partition_leaves_autovacuum", AsyncMock())
    monkeypatch.setattr(part, "_drop_detached_leaf_atomically", AsyncMock(return_value="removed"))
    fake_fhir = SimpleNamespace(db=SimpleNamespace(status=fake_status), _qt=lambda s, t: f'"{s}"."{t}"')
    plan = part.OverlayPartitionSwapPlan(
        "cand_parent",
        (),
        (part.OverlayPartitionSwapSlot("b00", "old_leaf", ("s1",), "cand_leaf", ("s1",), "new_leaf", "det_leaf"),),
        leaves_pre_detached=True,
    )
    await part.post_commit_partition_swap_cleanup(fake_fhir, "mrf", "provider_directory_address_overlay", plan)
    assert statements == ['ANALYZE ONLY "mrf"."provider_directory_address_overlay";']


@pytest.mark.asyncio
async def test_rehearse_and_attach_leaf_detaches_after_verification(monkeypatch):
    statements: list[str] = []

    async def fake_status(sql: str, **_kwargs: Any) -> str:
        statements.append(sql)
        return "OK"

    monkeypatch.setattr(part, "assert_leaf_indexes_match_parent", AsyncMock())
    monkeypatch.setattr(part, "_assert_single_leaf_index_count", AsyncMock())
    fake_fhir = SimpleNamespace(
        db=SimpleNamespace(status=fake_status),
        _qt=lambda s, t: f'"{s}"."{t}"',
        _q=lambda ident: f'"{ident}"',
        _bounded_identifier=lambda name: name,
        _address_overlay_index_name=lambda tbl, sfx: f"{tbl}_{sfx}",
    )
    await part._rehearse_and_attach_leaf(
        fake_fhir,
        "mrf",
        "cand_parent",
        "cand_leaf",
        ("s1",),
        AsyncMock(),
        leaf_options=part._LeafRehearsalOptions(detach_after_rehearsal=True, rehearsal_lock=asyncio.Lock()),
    )
    attach_idx = next(i for i, sql in enumerate(statements) if "ATTACH PARTITION" in sql)
    detach_idx = next(i for i, sql in enumerate(statements) if "DETACH PARTITION" in sql)
    assert attach_idx < detach_idx


@pytest.mark.asyncio
async def test_build_scoped_swap_slots_row_accounting_and_detach_only(monkeypatch):
    async def fake_status(sql: str, **_kwargs: Any) -> str:
        return "INSERT 0 5" if "old_leaf_a" in sql else "INSERT 0 2"

    async def fake_rehearse(*args: Any, **_kwargs: Any) -> None:
        await args[5]('"mrf"."new_l"')

    monkeypatch.setattr(part, "_rehearse_and_attach_leaf", fake_rehearse)
    names = iter(["det_a", "new_a", "det_b"])
    fake_fhir = SimpleNamespace(
        db=SimpleNamespace(status=fake_status),
        _qt=lambda s, t: f'"{s}"."{t}"',
        _provider_directory_address_overlay_columns=lambda: ("source_id",),
        _address_overlay_stage_table_name=lambda _run_id=None: next(names),
        _coerce_rowcount=lambda res: int(str(res).split()[-1]),
    )
    slots_by_key = {
        "b00": {
            "slot_label": "b00",
            "old_leaf": "old_leaf_a",
            "old_bound_values": ("s1", "s2"),
            "keep_sources": {"s1", "s2"},
            "delta_sources": {"s1"},
            "is_elephant": False,
            "bucket": 0,
            "chunk_idx": 0,
        },
        "b01": {
            "slot_label": "b01",
            "old_leaf": "old_leaf_b",
            "old_bound_values": ("s3",),
            "keep_sources": set(),
            "delta_sources": set(),
            "is_elephant": False,
            "bucket": 1,
            "chunk_idx": 0,
        },
    }
    build_ctx = part._ScopedSwapSlotBuildContext("run_x", "cand_parent", '"mrf"."delta"', ["s1", "s3"], None)
    planned, copied, swap_rows = await part._build_scoped_swap_slots(fake_fhir, "mrf", slots_by_key, build_ctx, [])
    assert len(planned) == 2
    assert planned[0].new_leaf == "new_a"
    assert planned[1].new_leaf is None and planned[1].detached_cleanup_name == "det_b"
    assert copied == 5 and swap_rows == 7


@pytest.mark.parametrize(
    ("source_id", "expected_bucket"),
    [("a", 2), ("b", 6), ("cms-npd", 10), ("Ä", 8)],
)
def test_overlay_hash_bucket_golden_vectors(source_id: str, expected_bucket: int):
    assert part.overlay_hash_bucket(source_id) == expected_bucket


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("old_bounds", "scoped_sources", "refresh_types", "expect_copy"),
    [
        (("s1",), ["s1"], None, False),
        (("s1", "s2"), ["s1"], None, True),
        (("s1",), ["s1"], ["Location"], True),
        ((), ["s1"], None, True),
    ],
)
async def test_populate_leaf_skip_full_replacement(
    old_bounds: tuple[str, ...],
    scoped_sources: list[str],
    refresh_types: list[str] | None,
    expect_copy: bool,
):
    executed_statements: list[str] = []

    async def fake_status(sql: str, **_kwargs: Any) -> str:
        executed_statements.append(sql)
        return "INSERT 0 5" if "old_leaf" in sql else "INSERT 0 2"

    fake_fhir = SimpleNamespace(
        db=SimpleNamespace(status=fake_status),
        _qt=lambda s, t: f'"{s}"."{t}"',
        _coerce_rowcount=lambda res: int(str(res).split()[-1]),
    )
    slot_by_field = {"old_leaf": "old_leaf", "old_bound_values": old_bounds, "delta_sources": {"s1"}}
    copied, inserted = await part._populate_replacement_leaf(
        fake_fhir, "mrf", '"mrf"."new_leaf"', slot_by_field, '"mrf"."delta"', "source_id", scoped_sources, refresh_types
    )
    assert any("old_leaf" in sql for sql in executed_statements) is expect_copy
    assert copied == (5 if expect_copy else 0)
    assert inserted == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("slot_count", "delta_rows", "expect_indexed"),
    [(2, 10_000, True), (2, 9_999, False), (1, 50_000, False)],
)
async def test_index_scoped_delta_thresholds(slot_count: int, delta_rows: int, expect_indexed: bool):
    executed_statements: list[str] = []

    async def fake_status(sql: str) -> str:
        executed_statements.append(sql)
        return "OK"

    fake_fhir = SimpleNamespace(
        db=SimpleNamespace(status=fake_status),
        _q=lambda ident: f'"{ident}"',
        _bounded_identifier=lambda name: name[:63],
    )
    slots_by_key = {f"k{idx}": {"delta_sources": {f"s{idx}"}} for idx in range(slot_count)}
    metrics_by_name: dict[str, Any] = {"inserted": delta_rows}
    index_name = await part._index_scoped_delta_if_needed(
        fake_fhir, "delta_t", '"mrf"."delta_t"', slots_by_key, metrics_by_name
    )
    assert (index_name is not None) is expect_indexed
    assert metrics_by_name["delta_source_indexed"] is expect_indexed
    if expect_indexed:
        assert executed_statements == [
            'CREATE INDEX "delta_t_source_idx" ON "mrf"."delta_t" (source_id);',
            'ANALYZE "mrf"."delta_t";',
        ]
    else:
        assert executed_statements == []


@pytest.mark.asyncio
async def test_dedupe_and_premise_sql_shape():
    from process import provider_directory_address_overlay_stage_ops as stage_ops

    executed_statements: list[str] = []

    async def fake_status(sql: str, **_kwargs: Any) -> str:
        executed_statements.append(sql)
        return "DELETE 0"

    fake_fhir = SimpleNamespace(
        db=SimpleNamespace(status=fake_status),
        _clean_source_id_list=lambda values: list(values or ()),
        _clean_text=lambda value: str(value).strip() if value else "",
        _coerce_rowcount=lambda _res: 0,
        _is_table_present=AsyncMock(return_value=True),
        _qt=lambda s, t: f'"{s}"."{t}"',
        ADDRESS_OVERLAY_DUPLICATE_ORDER="source_updated_at DESC NULLS LAST, published_at DESC, npi, address_key",
    )
    await stage_ops.dedupe_stage_rows(fake_fhir, '"mrf"."stage_t"', source_ids=["s1"], resource_types=["Location"])
    dedupe_sql = executed_statements[0]
    assert "WITH dup_keys AS MATERIALIZED" in dedupe_sql
    assert "HAVING count(*) > 1" in dedupe_sql
    assert dedupe_sql.count("source_id = ANY(CAST(:dedupe_source_ids AS varchar[]))") == 2
    assert dedupe_sql.count("resource_type = ANY(CAST(:dedupe_resource_types AS varchar[]))") == 2

    await stage_ops.backfill_stage_premise_keys(fake_fhir, "mrf", '"mrf"."stage_t"')
    premise_cte = executed_statements[1].split("UPDATE ", 1)[0]
    assert "stage_source.premise_key IS DISTINCT FROM archive.premise_key" in premise_cte


@pytest.mark.asyncio
async def test_swap_build_records_cutover_timings(monkeypatch):
    swap_plan = part.OverlayPartitionSwapPlan("cand_parent", (), (), owner_run_id="run_t")
    monkeypatch.setattr(part, "build_scoped_partition_swap_stage", AsyncMock(return_value=({"inserted": 1}, swap_plan)))
    monkeypatch.setattr(part, "post_commit_partition_swap_cleanup", AsyncMock(return_value={"removed": 0, "busy": 0}))

    async def fake_swap(*_args: Any, **_kwargs: Any) -> None:
        timings = part._SWAP_CUTOVER_TIMINGS.get()
        assert timings is not None
        timings["live_lock_started"] = 10.0
        timings["install_seconds"] = 0.25

    clock_values = iter([9.5, 10.4])
    monkeypatch.setattr(overlay_cutover, "time", SimpleNamespace(monotonic=lambda: next(clock_values)))
    fake_fhir = SimpleNamespace(
        PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE="provider_directory_address_overlay",
        _address_overlay_query_params=lambda _run_id, _sources: {},
        _address_overlay_publish_result=lambda metrics, **_kw: dict(metrics),
        _swap_address_overlay_stage=fake_swap,
        _qt=lambda s, t: f'"{s}"."{t}"',
    )
    req = overlay_cutover._ScopedOverlayBuildRequest(
        schema="mrf",
        owner_run_id="run_t",
        run_id="run_t",
        source_ids=["s1"],
        components=["organization"],
        target_ref='"mrf"."provider_directory_address_overlay"',
        build_fence=None,
        defer_cutover=False,
        orphan_stage_cleanup={},
    )
    metrics_out = await overlay_cutover._run_scoped_partition_swap_build(fake_fhir, req)
    assert metrics_out["cutover_seconds"] == pytest.approx(0.9)
    assert metrics_out["cutover_lock_hold_seconds"] == pytest.approx(0.4)
    assert metrics_out["cutover_install_seconds"] == 0.25


@pytest.mark.asyncio
async def test_swap_timings_retry_and_publish_metrics(monkeypatch):
    clock_values = iter([10.0, 10.6, 11.2, 11.3, 12.0])
    monkeypatch.setattr(part, "time", SimpleNamespace(monotonic=lambda: next(clock_values)))
    plan = part.OverlayPartitionSwapPlan("cand_p", (), (), owner_run_id="run_t")
    lock_attempts: list[int] = []

    async def flaky_lock(sql: str) -> None:
        if "provider_directory_address_overlay" in sql:
            lock_attempts.append(1)
            if len(lock_attempts) == 1:
                raise RuntimeError("55P03")

    fake_fhir = SimpleNamespace(_qt=lambda s, t: f'"{s}"."{t}"')
    with part.capture_partition_swap_timings() as timings_by_stage:
        part.reset_partition_swap_attempt_timings()
        with pytest.raises(RuntimeError, match="55P03"):
            await part.lock_partition_swap_relations_nowait(
                flaky_lock, fake_fhir, "mrf", "provider_directory_address_overlay", plan
            )
        assert "live_lock_started" not in timings_by_stage
        part.record_partition_swap_lock_released()
        part.reset_partition_swap_attempt_timings()
        await part.lock_partition_swap_relations_nowait(
            flaky_lock, fake_fhir, "mrf", "provider_directory_address_overlay", plan
        )
        timings_by_stage["install_seconds"] = 0.08
        part.record_partition_swap_lock_released()
        timings_by_stage["max_lock_hold_seconds"] = max(timings_by_stage["max_lock_hold_seconds"], 0.6)
    metrics_by_name: dict[str, Any] = {}
    part.record_partition_swap_timings(metrics_by_name, timings_by_stage, 9.8, next(clock_values))
    assert metrics_by_name["cutover_lock_hold_seconds"] == pytest.approx(0.6)
    assert metrics_by_name["cutover_max_lock_hold_seconds"] == pytest.approx(0.6)
    assert metrics_by_name["cutover_lock_attempts"] == 2
    assert metrics_by_name["cutover_install_seconds"] == 0.08
    published = fhir._address_overlay_publish_result(
        {
            "stage_rows": 10,
            "inserted": 10,
            "inserted_by_component": {},
            "duplicates_removed": 0,
            "copied_existing": 0,
            "swap_stage_rows": 10,
            "delta_source_indexed": True,
        },
        source_ids=["src_a"],
        target_ref='"mrf"."provider_directory_address_overlay"',
    )
    assert published["delta_source_indexed"] is True
