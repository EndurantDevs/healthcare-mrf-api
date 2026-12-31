# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Contract tests for the extracted api.ptg_serving.sidecars package and facade."""

from __future__ import annotations

import ast
import importlib
import subprocess
import sys
from pathlib import Path

import pytest

from api import ptg2_db_sidecars
from api.ptg_serving import sidecars as sidecars_pkg
from api.ptg_serving.sidecars import (
    compat,
    forward_batch,
    forward_decode,
    forward_index,
    forward_prefix,
    forward_rows,
    logical_blocks,
    models,
    pages_and_graph,
    price_atoms,
    provider_codes,
    shards,
)
from process.ptg_parts.ptg2_manifest_artifacts import ManifestReadLimitError, PTG2ManifestArtifactError


def _imported_module_names(module_path: Path) -> set[str]:
    tree = ast.parse(module_path.read_text(encoding="utf-8"))
    imported_modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module:
            imported_modules.add(node.module)
            imported_modules.update(f"{node.module}.{alias.name}" for alias in node.names)
        elif isinstance(node, ast.Import):
            imported_modules.update(alias.name for alias in node.names)
    return imported_modules


def test_sidecars_subpackage_has_no_facade_imports_and_loads_cleanly(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify api.ptg_serving.sidecars never imports api.ptg2_db_sidecars and tolerates absent facade."""

    sidecars_dir = Path(sidecars_pkg.__file__).resolve().parent
    for module_path in sorted(sidecars_dir.glob("*.py")):
        assert "api.ptg2_db_sidecars" not in _imported_module_names(module_path), f"{module_path.name} imports facade"

    fallback_marker = object()
    monkeypatch.delitem(sys.modules, "api.ptg2_db_sidecars", raising=False)
    assert compat.sidecars_override("MAX_PRICE_MEMBERSHIP_CACHED_BLOCKS", fallback_marker) is fallback_marker

    isolated_import_script = (
        "import importlib, pathlib, sys, types\n"
        "api_pkg = types.ModuleType('api')\n"
        "api_pkg.__package__ = 'api'\n"
        "api_pkg.__path__ = [str(pathlib.Path('api').resolve())]\n"
        "sys.modules['api'] = api_pkg\n"
        "class _ForbidFacade:\n"
        "    def find_spec(self, fullname, *_args):\n"
        "        if fullname == 'api.ptg2_db_sidecars':\n"
        "            raise AssertionError('unexpected facade import')\n"
        "        return None\n"
        "sys.meta_path.insert(0, _ForbidFacade())\n"
        "pkg = importlib.import_module('api.ptg_serving.sidecars')\n"
        "assert 'api.ptg2_db_sidecars' not in sys.modules\n"
        "assert len(pkg.__all__) >= 30\n"
    )
    completed = subprocess.run(
        [sys.executable, "-c", isolated_import_script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr


def test_sidecars_facade_reexport_identity() -> None:
    """Confirm every public export and key private helper matches its canonical module."""

    for export_name in sidecars_pkg.__all__:
        assert hasattr(ptg2_db_sidecars, export_name), export_name
        assert getattr(ptg2_db_sidecars, export_name) is getattr(sidecars_pkg, export_name)

    canonical_pairs = (
        (models, "ForwardReadBudget"),
        (models, "_ForwardLookupOptions"),
        (shards, "_discover_forward_shard_keys"),
        (shards, "_shared_serving_binary_payload_rows_for_keys"),
        (forward_decode, "_visit_forward_occurrences"),
        (forward_rows, "lookup_code_rows_from_db"),
        (forward_prefix, "_ForwardPrefixCollector"),
        (forward_prefix, "lookup_serving_binary_by_code_prefix_from_db"),
        (forward_batch, "_forward_batch_shards_and_filters"),
        (forward_index, "lookup_forward_price_index_from_db"),
        (logical_blocks, "_shared_logical_blocks_by_key"),
        (provider_codes, "lookup_shared_provider_code_intersections_from_db"),
        (price_atoms, "_preflight_price_membership_aliases_from_db"),
        (pages_and_graph, "lookup_shared_graph_members_from_db"),
    )
    for submodule, symbol_name in canonical_pairs:
        assert getattr(ptg2_db_sidecars, symbol_name) is getattr(submodule, symbol_name)


def test_sidecars_override_respects_facade_monkeypatches(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify facade monkeypatches propagate through compat.sidecars_override."""

    assert compat.sidecars_override("MAX_PRICE_MEMBERSHIP_CACHED_BLOCKS", 123) == (
        ptg2_db_sidecars.MAX_PRICE_MEMBERSHIP_CACHED_BLOCKS
    )
    monkeypatch.setattr(ptg2_db_sidecars, "MAX_PRICE_MEMBERSHIP_CACHED_BLOCKS", 1)
    with pytest.raises(ManifestReadLimitError, match="identity index exceeds"):
        price_atoms._price_membership_read_record_limit(cached_block_count=1, missing_block_count=1)

    assert forward_decode._has_default_forward_fragment_hooks() is True
    monkeypatch.setattr(ptg2_db_sidecars, "_dense_source_key_at", lambda *_args, **_kwargs: 0)
    assert forward_decode._has_default_forward_fragment_hooks() is False

    monkeypatch.setattr(ptg2_db_sidecars, "forward_price_row_retention_upper_bound", lambda _count: 987654)
    assert models.forward_price_index_retention_upper_bound(1, 1) >= 987654

    for map_const in (
        "_AUDIT_INTEGER_MAP_BYTES",
        "_AUDIT_INTEGER_MAP_BUCKET_BYTES",
        "_AUDIT_INTEGER_SET_MEMBERSHIP_BYTES",
    ):
        assert hasattr(ptg2_db_sidecars, map_const)


@pytest.mark.asyncio
async def test_facade_async_monkeypatch_routes_through_extracted_module(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify async facade overrides intercept calls made inside extracted modules."""

    observed_calls: list[tuple[int, int, tuple[int, ...]]] = []

    async def fake_fetch_graph_members(
        _session,
        *,
        schema_name: str,
        snapshot_key: int,
        direction: int,
        owner_keys,
    ) -> dict[int, tuple[int, ...]]:
        assert schema_name == "mrf"
        normalized_owners = tuple(owner_keys)
        observed_calls.append((snapshot_key, direction, normalized_owners))
        return {owner_key: (owner_key + 10,) for owner_key in normalized_owners}

    monkeypatch.setattr(ptg2_db_sidecars, "fetch_shared_graph_members", fake_fetch_graph_members)
    members_by_owner = await pages_and_graph.lookup_shared_graph_members_from_db(
        object(),
        shared_snapshot_key=7,
        direction=1,
        owner_keys=(3, 5),
    )
    assert members_by_owner == {3: (13,), 5: (15,)}
    assert observed_calls == [(7, 1, (3, 5))]

    async def fake_load_range_keys(_session, **_kwargs) -> dict[int, tuple[int, ...]]:
        return {5: (5000,)}

    monkeypatch.setattr(ptg2_db_sidecars, "load_v4_finalizer_range_keys", fake_load_range_keys)
    assert await forward_prefix.has_serving_binary_code_block(object(), 5, shared_snapshot_key=7) is True


@pytest.mark.asyncio
async def test_narrowed_input_and_cursor_validation_guards() -> None:
    """Verify tightened snapshot, shard-row, occurrence, and cursor guards raise expected errors."""

    with pytest.raises(PTG2ManifestArtifactError, match="missing"):
        shards._required_shared_snapshot_key(None)

    with pytest.raises(TypeError, match="NoneType"):
        await shards._collect_forward_shard_keys(
            [{"code_key": None, "block_key": 0}],
            normalized_code_keys=(0,),
            provider_shard_span=1024,
            temporary_retention=None,
        )

    with pytest.raises(ValueError):
        await shards._collect_forward_shard_keys(
            [{"code_key": "bad", "block_key": None}],
            normalized_code_keys=(0,),
            provider_shard_span=1024,
            temporary_retention=None,
        )

    with pytest.raises(PTG2ManifestArtifactError, match="occurrence count is invalid"):
        forward_decode._visit_single_source_forward_occurrences(
            b"",
            0,
            price_key_count=0,
            occurrence_consumer=None,
            first_occurrence_consumer=None,
            price_item_count=None,
            previous_occurrence=(1, 0),
        )

    block_hash = b"\x11" * 32
    view = models._ForwardBatchFragmentView(
        code_key=1,
        block_key=1024,
        fragment_no=0,
        provider_key_min=0,
        provider_key_max=1024,
        provider_filter=None,
        source_filter=None,
        occurrence_filter=None,
        fragment_row={"_block_hash": block_hash},
    )
    invalid_parsed = models._ParsedForwardFragment(
        first_provider_set_key=0,
        first_occurrence=(0, 0),
        last_cursor=models._ForwardFragmentCursor(provider_set_key=None, occurrence=None),
        source_count=1,
    )
    with pytest.raises(PTG2ManifestArtifactError, match="outside its forward shard"):
        forward_index._emit_forward_batch_logical_views(
            (view,),
            {("physical", block_hash): invalid_parsed},
            {(1, 1024, 0): ()},
            lambda *_args: None,
        )


def test_every_sidecars_submodule_is_importable_directly() -> None:
    """Confirm all sidecars submodules expose clean top-level module imports."""

    module_names = (
        "api.ptg_serving",
        "api.ptg_serving.sidecars",
        "api.ptg_serving.sidecars.compat",
        "api.ptg_serving.sidecars.models",
        "api.ptg_serving.sidecars.shards",
        "api.ptg_serving.sidecars.forward_decode",
        "api.ptg_serving.sidecars.forward_rows",
        "api.ptg_serving.sidecars.forward_prefix",
        "api.ptg_serving.sidecars.forward_batch",
        "api.ptg_serving.sidecars.forward_index",
        "api.ptg_serving.sidecars.logical_blocks",
        "api.ptg_serving.sidecars.provider_codes",
        "api.ptg_serving.sidecars.price_atoms",
        "api.ptg_serving.sidecars.pages_and_graph",
    )
    for module_name in module_names:
        loaded_module = importlib.import_module(module_name)
        assert loaded_module.__name__ == module_name
