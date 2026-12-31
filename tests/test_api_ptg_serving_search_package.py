# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Contract tests for the extracted graph_location, expansion, and search packages."""

from __future__ import annotations

import importlib
import logging
import subprocess
import sys
from collections import OrderedDict, UserDict
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from sanic.exceptions import ServiceUnavailable

import api.ptg2_serving as ptg2_serving
from api.ptg2_online_work import PTG2OnlineWorkBudgetExceeded
from api.ptg2_types import PTG2ServingTables
from api.ptg_serving.expansion import (
    budgets,
    cache,
    exact_billing,
    geo_completion,
    geo_rates,
    incremental,
    provider_rows,
    strict_cost,
    v4_taxonomy_direct,
    v4_taxonomy_pattern,
    v4_taxonomy_shared,
)
from api.ptg_serving.graph_location import candidates, matches, scope
from api.ptg_serving.search import (
    factorized_cards,
    index,
    manifest_items,
    manifest_response,
    manifest_search,
    provider_procedures,
)

_EXTRACTED_MODULES = (
    "api.ptg_serving.graph_location.candidates",
    "api.ptg_serving.graph_location.scope",
    "api.ptg_serving.graph_location.matches",
    "api.ptg_serving.expansion.budgets",
    "api.ptg_serving.expansion.cache",
    "api.ptg_serving.expansion.exact_billing",
    "api.ptg_serving.expansion.provider_rows",
    "api.ptg_serving.expansion.geo_rates",
    "api.ptg_serving.expansion.incremental",
    "api.ptg_serving.expansion.v4_taxonomy_shared",
    "api.ptg_serving.expansion.v4_taxonomy_pattern",
    "api.ptg_serving.expansion.v4_taxonomy_direct",
    "api.ptg_serving.expansion.geo_completion",
    "api.ptg_serving.expansion.strict_cost",
    "api.ptg_serving.search.manifest_response",
    "api.ptg_serving.search.manifest_items",
    "api.ptg_serving.search.manifest_search",
    "api.ptg_serving.search.factorized_cards",
    "api.ptg_serving.search.provider_procedures",
    "api.ptg_serving.search.index",
)


def test_extracted_search_subpackages_do_not_import_serving_facade() -> None:
    """Extracted search, expansion, and graph_location modules import without api.ptg2_serving.

    Uses a namespace stub for ``api`` to bypass ``api/__init__.py``'s eager blueprint imports
    and installs a meta-path finder that forbids importing ``api.ptg2_serving``.
    """

    repo_root = Path(__file__).resolve().parents[1]
    script = f"""
import importlib
import sys
import types
from pathlib import Path

api_pkg = types.ModuleType("api")
api_pkg.__path__ = [str(Path({str(repo_root)!r}) / "api")]
sys.modules["api"] = api_pkg

class _ForbidServingFacade:
    def find_spec(self, fullname, path=None, target=None):
        if fullname == "api.ptg2_serving":
            raise AssertionError("extracted module imported api.ptg2_serving")
        return None

sys.meta_path.insert(0, _ForbidServingFacade())
for mod_name in {_EXTRACTED_MODULES!r}:
    importlib.import_module(mod_name)
assert "api.ptg2_serving" not in sys.modules
"""
    completed = subprocess.run(
        [sys.executable, "-c", script],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_serving_facade_reexports_match_extracted_search_objects() -> None:
    """Public and internal facade re-exports keep exact object identity."""

    expected_reexports = (
        ("search_current_ptg2_index", index.search_current_ptg2_index),
        ("search_ptg2_serving_table", manifest_search.search_ptg2_serving_table),
        ("search_ptg2_provider_procedures", provider_procedures.search_ptg2_provider_procedures),
        ("_search_manifest_serving_table", manifest_search._search_manifest_serving_table),
        ("_strict_cost_provider_expansion_selection", strict_cost._strict_cost_provider_expansion_selection),
        ("_procedure_details_for_rows", manifest_response._procedure_details_for_rows),
        ("_search_factorized_plan_release_cards", factorized_cards._search_factorized_plan_release_cards),
        ("_ptg2_manifest_location_provider_matches", matches._ptg2_manifest_location_provider_matches),
        ("_version_three_explicit_npi_graph_scope", scope._version_three_explicit_npi_graph_scope),
        ("_graph_location_candidates", candidates._graph_location_candidates),
        ("_PTG2_PROVIDER_EXPANSION_SELECTION_CACHE", cache._PTG2_PROVIDER_EXPANSION_SELECTION_CACHE),
        ("_geo_rate_selection_budget", budgets._geo_rate_selection_budget),
        ("_billing_associations_for_exact_npi_request", exact_billing._billing_associations_for_exact_npi_request),
        ("_selected_provider_rows_by_set", provider_rows._selected_provider_rows_by_set),
        ("_select_geo_filtered_rate_prefix", geo_rates._select_geo_filtered_rate_prefix),
        ("_select_v4_provider_expansion", incremental._select_v4_provider_expansion),
        ("_v4_inferred_taxonomy_projection_rule", v4_taxonomy_shared._v4_inferred_taxonomy_projection_rule),
        ("_select_v4_pattern_taxonomy_expansion", v4_taxonomy_pattern._select_v4_pattern_taxonomy_expansion),
        ("_select_v4_taxonomy_expansion", v4_taxonomy_direct._select_v4_taxonomy_expansion),
        ("_geo_provider_expansion_completion", geo_completion._geo_provider_expansion_completion),
    )
    for attr_name, target_obj in expected_reexports:
        assert getattr(ptg2_serving, attr_name) is target_obj
    assert hasattr(ptg2_serving, "sa_db")
    assert callable(manifest_items._parse_manifest_search_plan)
    for mod_name in _EXTRACTED_MODULES:
        assert importlib.import_module(mod_name) is not None


@pytest.mark.asyncio
async def test_facade_monkeypatches_propagate_into_search_and_expansion_modules(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Monkeypatching facade helpers intercepts extracted graph, expansion, and search callers."""

    seen_manifest_ids: list[object] = []

    def patched_manifest_id(raw_value: object) -> str:
        seen_manifest_ids.append(raw_value)
        return f"patched:{raw_value}"

    monkeypatch.setattr(ptg2_serving, "_ptg2_manifest_id", patched_manifest_id)
    set_ids = budgets._v4_rate_scope_set_ids(
        [{"_ptg_provider_set_key": 7, "provider_set_global_id_128": "abc"}],
        (7,),
    )
    assert set_ids == {7: "patched:abc"}
    assert seen_manifest_ids == ["abc"]

    captured_calls: list[tuple[str, str]] = []

    async def fake_read_serving_tables(_session, snapshot_id: str, **_kwargs):
        captured_calls.append(("read_serving_tables", snapshot_id))
        return SimpleNamespace(source_key="src-1", uses_v4_graph=False, uses_shared_blocks=True)

    async def fake_search_manifest(_session, snapshot_id: str, args: dict[str, object], *_rest):
        captured_calls.append(("_search_manifest_serving_table", f"{snapshot_id}:{args.get('source_key')}"))
        return {"items": []}

    monkeypatch.setattr(ptg2_serving, "read_serving_tables", fake_read_serving_tables)
    monkeypatch.setattr(ptg2_serving, "_require_strict_shared_v3", lambda _tables: None)
    monkeypatch.setattr(ptg2_serving, "_search_manifest_serving_table", fake_search_manifest)
    response = await manifest_search.search_ptg2_serving_table(
        object(), "snap-1", {}, SimpleNamespace(limit=5, offset=0)
    )
    assert response == {"items": []}
    assert captured_calls == [
        ("read_serving_tables", "snap-1"),
        ("_search_manifest_serving_table", "snap-1:src-1"),
    ]

    monkeypatch.setattr(ptg2_serving, "_PTG2_PROVIDER_EXPANSION_SELECTION_CACHE_MAX_BYTES", 0)
    monkeypatch.setattr(ptg2_serving, "_provider_expansion_selection_retained_weight", lambda _sel: 1)
    test_cache = {}
    monkeypatch.setattr(ptg2_serving, "_PTG2_PROVIDER_EXPANSION_SELECTION_CACHE", test_cache)
    selection = cache._ProviderExpansionSelection([], {}, {}, True)
    returned_selection = cache._cache_provider_expansion_selection((1, "snap-1", 10, False, "sig"), selection)
    assert returned_selection.exhausted is True
    assert test_cache == {}


@pytest.mark.asyncio
async def test_procedure_details_logs_redacted_warning_and_propagates_service_unavailable(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Optional procedure-detail failures log only operation/error_type and keep ServiceUnavailable raising."""

    secret_detail = "secret-db-token-should-not-log"
    seen_queries: list[str] = []

    async def fail_runtime(_session, statement, _params):
        seen_queries.append(str(statement))
        raise RuntimeError(secret_detail)

    monkeypatch.setattr(ptg2_serving, "PTG2_SCHEMA", "custom_schema")
    monkeypatch.setattr(ptg2_serving, "_optional_ptg2_query", fail_runtime)
    caplog.set_level(logging.WARNING, logger=manifest_response.logger.name)
    details = await manifest_response._procedure_details_for_rows(
        object(),
        [{"reported_code_system": "CPT", "reported_code": "99213"}],
    )
    assert details == {}
    assert len(seen_queries) == 1
    assert "custom_schema.code_catalog" in seen_queries[0]
    assert len(caplog.records) == 1
    log_record = caplog.records[0]
    assert log_record.levelno == logging.WARNING
    assert log_record.exc_info is None
    assert log_record.exc_text is None
    warning_message = log_record.getMessage()
    assert "operation=procedure_details_for_rows" in warning_message
    assert "error_type=RuntimeError" in warning_message
    assert secret_detail not in warning_message
    assert "custom_schema" not in warning_message
    assert "code_catalog" not in warning_message
    assert "99213" not in warning_message

    async def fail_unavailable(_session, _statement, _params):
        raise ServiceUnavailable("database unavailable")

    monkeypatch.setattr(ptg2_serving, "_optional_ptg2_query", fail_unavailable)
    caplog.clear()
    with pytest.raises(ServiceUnavailable):
        await manifest_response._procedure_details_for_rows(
            object(),
            [{"reported_code_system": "CPT", "reported_code": "99213"}],
        )
    assert caplog.records == []


@pytest.mark.asyncio
async def test_strict_cost_geo_request_validates_inferred_taxonomy_projection_before_reads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Geographic strict-cost expansion still fails closed on missing V4 inferred-taxonomy projections."""

    budget_calls: list[bool] = []

    def fail_if_budget_reached(_serving_tables):
        budget_calls.append(True)
        raise AssertionError("geo budget must not run before inferred-taxonomy validation")

    monkeypatch.setattr(ptg2_serving, "_geo_rate_selection_budget", fail_if_budget_reached)
    tables = PTG2ServingTables(
        snapshot_id="snap-1",
        arch_version="postgres_binary_v3",
        storage_generation=ptg2_serving.PTG2_V4_SHARED_GENERATION,
        cold_lookup_contract="ptg_v3_cold_v2",
        shared_block_layout="packed_snapshot_maps_v4",
        shared_snapshot_key=7,
        source_count=1,
        provider_graph_v4_inferred_taxonomy_candidates=None,
    )
    assert tables.uses_v4_graph is True
    with pytest.raises(PTG2OnlineWorkBudgetExceeded, match="inferred_taxonomy_projection"):
        await strict_cost._strict_cost_provider_expansion_selection(
            object(),
            tables,
            code_rows=[{"code_key": 1, "rate_count": 3}],
            args={"plan_id": "plan-1", "code_system": "CPT", "code": "70553", "zip5": "60611"},
            snapshot_id="snap-1",
            source_trace_set_hash=None,
            network_names=[],
            target_count=5,
            descending=False,
        )
    assert budget_calls == []


def test_ranked_materialization_preserves_identity_and_plan_short_circuits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Non-dict mappings keep identity after materialization, and planning preserves short-circuits."""

    mapping_row = UserDict(
        {
            "provider_set_global_id_128": "01" * 16,
            "reported_code_system": "CPT",
            "reported_code": "99213",
            "negotiation_arrangement": "ffs",
            "source_key": 1,
        }
    )
    provider_row = {"npi": 1234567890, "provider_name": "Example"}
    key = cache._provider_expansion_key(mapping_row, npi=1234567890)
    selection = cache._ProviderExpansionSelection(
        row_data=[mapping_row],
        providers_by_set={"01" * 16: [provider_row]},
        rank_by_key={key: 0},
        exhausted=True,
    )
    materialization = cache._ranked_provider_expansion_materialization(selection)
    assert len(materialization.row_data) == 1
    assert isinstance(materialization.row_data[0], dict)
    assert materialization.providers_for(materialization.row_data[0]) == (provider_row,)

    limit_calls: list[bool] = []

    def unexpected_limit_call() -> int:
        limit_calls.append(True)
        return 100

    monkeypatch.setattr(ptg2_serving, "_ptg2_manifest_location_match_limit", unexpected_limit_call)
    minimal_v3_tables = cast(Any, SimpleNamespace(uses_v4_graph=False))
    plan = manifest_items._parse_manifest_search_plan(
        "snap-1",
        {"plan_id": "plan-1", "code_system": "CPT", "code": "99213", "state": "IL", "order_by": "distance"},
        SimpleNamespace(limit=10, offset=0),
        minimal_v3_tables,
        "product_search",
    )
    assert plan is not None
    assert plan.strict_cost_provider_expansion is False
    assert limit_calls == []
    cost_plan = manifest_items._parse_manifest_search_plan(
        "snap-1",
        {"plan_id": "plan-1", "code_system": "CPT", "code": "99213", "state": "IL", "order_by": "total_allowed_amount"},
        SimpleNamespace(limit=10, offset=0),
        minimal_v3_tables,
        "product_search",
    )
    assert cost_plan is not None
    assert cost_plan.strict_cost_provider_expansion is False
    assert len(limit_calls) >= 1


def test_network_serving_tables_cache_respects_max_entries_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Patching _PTG2_NETWORK_SERVING_TABLES_CACHE_MAX_ENTRIES bounds network descriptor eviction."""

    bounded_cache: OrderedDict[str, object] = OrderedDict()
    monkeypatch.setattr(ptg2_serving, "_PTG2_NETWORK_SERVING_TABLES_CACHE", bounded_cache)
    monkeypatch.setattr(ptg2_serving, "_PTG2_NETWORK_SERVING_TABLES_CACHE_MAX_ENTRIES", 1)
    index._cache_network_serving_tables(PTG2ServingTables(snapshot_id="snap-a", physical_binding=None))
    index._cache_network_serving_tables(PTG2ServingTables(snapshot_id="snap-b", physical_binding=None))
    assert list(bounded_cache) == ["snap-b"]
