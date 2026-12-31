# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Contract tests for the extracted api.ptg_serving core subpackages."""

from __future__ import annotations

import logging
import subprocess
import sys
from collections import OrderedDict
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
from sanic.exceptions import ServiceUnavailable

import api.ptg2_serving as ptg2_serving
from api.ptg2_candidate_audit_capacity import CandidateAuditDecodedRetentionBudget
from api.ptg2_types import PTG2ServingTables
from api.ptg_serving.address import contact, corroboration, evidence, models, provenance
from api.ptg_serving.hydration import (
    enrichment,
    membership_rows,
    membership_sql,
    membership_templates,
    prices,
    rate_merging,
)
from api.ptg_serving.manifests import forward_pages, forward_rows, reverse, scope
from api.ptg_serving.v4_graph import lookups, primitives, projection, sources, traversal

_EXTRACTED_MODULES = (
    "api.ptg_serving.compat",
    "api.ptg_serving.address.models",
    "api.ptg_serving.address.contact",
    "api.ptg_serving.address.evidence",
    "api.ptg_serving.address.corroboration",
    "api.ptg_serving.address.provenance",
    "api.ptg_serving.manifests.scope",
    "api.ptg_serving.manifests.forward_pages",
    "api.ptg_serving.manifests.forward_rows",
    "api.ptg_serving.manifests.reverse",
    "api.ptg_serving.v4_graph.primitives",
    "api.ptg_serving.v4_graph.projection",
    "api.ptg_serving.v4_graph.sources",
    "api.ptg_serving.v4_graph.traversal",
    "api.ptg_serving.v4_graph.lookups",
    "api.ptg_serving.hydration.prices",
    "api.ptg_serving.hydration.rate_merging",
    "api.ptg_serving.hydration.enrichment",
    "api.ptg_serving.hydration.membership_templates",
    "api.ptg_serving.hydration.membership_sql",
    "api.ptg_serving.hydration.membership_rows",
)


def test_ptg_serving_core_subpackages_do_not_import_facade() -> None:
    """No extracted api.ptg_serving module imports api.ptg2_serving.

    Stubs the top-level ``api`` package as a namespace module because
    ``api/__init__.py`` eagerly loads application blueprints that import
    ``api.ptg2_serving`` independently of ``api.ptg_serving``.
    """

    repo_root = Path(__file__).resolve().parents[1]
    script = "\n".join(
        [
            "import importlib, pathlib, sys, types",
            "api_pkg = types.ModuleType('api')",
            f"api_pkg.__path__ = [str(pathlib.Path({str(repo_root / 'api')!r}))]",
            "sys.modules['api'] = api_pkg",
            "class _ForbidFacade:",
            "    def find_spec(self, fullname, path=None, target=None):",
            "        if fullname == 'api.ptg2_serving':",
            "            raise AssertionError('api.ptg2_serving must not be imported')",
            "        return None",
            "sys.meta_path.insert(0, _ForbidFacade())",
            f"for mod_name in {_EXTRACTED_MODULES!r}:",
            "    importlib.import_module(mod_name)",
            "assert 'api.ptg2_serving' not in sys.modules",
        ]
    )
    completed = subprocess.run(
        [sys.executable, "-c", script],
        cwd=str(repo_root),
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_ptg2_serving_facade_reexports_extracted_objects() -> None:
    """Facade attributes remain identical objects to extracted submodule definitions."""

    pairs = (
        ("PTG2LocationScopeError", models.PTG2LocationScopeError),
        ("_is_relation_available", models._is_relation_available),
        ("_ptg2_table_columns", contact._ptg2_table_columns),
        ("_address_verification_payload", evidence._address_verification_payload),
        ("_overlay_provider_directory_corroboration", corroboration._overlay_provider_directory_corroboration),
        ("_hydrate_address_provenance", provenance._hydrate_address_provenance),
        ("_shared_v3_code_scope_sql", scope._shared_v3_code_scope_sql),
        ("_version_three_provider_counts_for_keys", forward_pages._version_three_provider_counts_for_keys),
        ("_shared_rows_for_code", forward_rows._shared_rows_for_code),
        ("_version_three_reverse_selection", reverse._version_three_reverse_selection),
        ("_shared_provider_group_ids_for_keys", primitives._shared_provider_group_ids_for_keys),
        ("_cached_provider_npi_prefixes", projection._cached_provider_npi_prefixes),
        ("_v4_sets_by_npi_reverse", sources._v4_sets_by_npi_reverse),
        ("_v4_npi_prefixes_by_set", traversal._v4_npi_prefixes_by_set),
        ("_provider_npis_for_sets", lookups._provider_npis_for_sets),
        ("_version_three_prices_by_key", prices._version_three_prices_by_key),
        ("_merge_ptg2_provider_rate_items", rate_merging._merge_ptg2_provider_rate_items),
        ("_enriched_provider_rows_for_npis", enrichment._enriched_provider_rows_for_npis),
        ("_membership_geo_sql", membership_templates._membership_geo_sql),
        ("_membership_location_query", membership_sql._membership_location_query),
        ("_membership_location_rows", membership_rows._membership_location_rows),
    )
    for attr_name, extracted_obj in pairs:
        assert getattr(ptg2_serving, attr_name) is extracted_obj
    assert ptg2_serving._optional_decimal("42.50") == Decimal("42.50")


def test_facade_schema_and_cache_monkeypatches_propagate(monkeypatch: pytest.MonkeyPatch) -> None:
    """Patching PTG2_SCHEMA or caches on api.ptg2_serving propagates into submodules."""

    monkeypatch.setattr(ptg2_serving, "PTG2_SCHEMA", "custom_ptg_schema")
    assert "custom_ptg_schema.npi" in contact._ptg2_individual_npi_exists_sql("source.npi")
    assert scope._shared_v3_provider_set_table(None) == "custom_ptg_schema.ptg2_v3_provider_set"

    isolated_cache: OrderedDict[tuple[int | str, str], tuple[int, tuple[int, ...], bool]] = OrderedDict()
    monkeypatch.setattr(ptg2_serving, "_PTG2_PROVIDER_NPI_PREFIX_CACHE", isolated_cache)
    monkeypatch.setattr(ptg2_serving, "_PTG2_PROVIDER_NPI_PREFIX_CACHE_MAX_ENTRIES", 1)
    tables = PTG2ServingTables(
        snapshot_id="snap-1",
        arch_version="postgres_binary_v3",
        storage_generation="shared_blocks_v4",
        cold_lookup_contract="ptg_v3_cold_v2",
        shared_block_layout="packed_snapshot_maps_v4",
        shared_snapshot_key=42,
        source_count=1,
    )
    projection._cache_provider_npi_prefix(tables, "set-a", 5, (101, 102), is_complete=True)
    projection._cache_provider_npi_prefix(tables, "set-b", 5, (201,), is_complete=True)
    assert list(isolated_cache.keys()) == [(42, "set-b")]
    cached, missing = projection._cached_provider_npi_prefixes(tables, ("set-a", "set-b"), 5)
    assert cached == {"set-b": (201,)}
    assert missing == ("set-a",)


def test_facade_price_row_key_and_manifest_id_monkeypatches_propagate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Patching _price_row_key and _ptg2_manifest_id on api.ptg2_serving intercepts extracted helpers."""

    seen_calls: list[dict[str, object]] = []
    original_price_row_key = ptg2_serving._price_row_key

    def counted_price_row_key(item: dict[str, object]) -> str:
        seen_calls.append(item)
        return original_price_row_key(item)

    monkeypatch.setattr(ptg2_serving, "_price_row_key", counted_price_row_key)
    ref_a = "a" * 32
    ref_b = "b" * 32
    ref_c = "c" * 32
    ref_d = "d" * 32
    merged_rates = rate_merging._merge_ptg2_provider_rate_items(
        [
            {
                "npi": 1234567890,
                "location_hash": "loc-1",
                "reported_code_system": "CPT",
                "reported_code": "99213",
                "provider_set_hash": ref_a,
                "price_set_hash": ref_b,
                "rate_pack_hash": ref_c,
                "prices": [{"negotiated_rate": 100.0}],
                "source_trace": [{"source": "one"}],
            },
            {
                "npi": 1234567890,
                "location_hash": "loc-1",
                "reported_code_system": "CPT",
                "reported_code": "99213",
                "provider_set_hash": ref_a,
                "price_set_hash": ref_b,
                "rate_pack_hash": ref_d,
                "prices": [{"negotiated_rate": 110.0}],
                "source_trace": [{"source": "two"}],
            },
        ]
    )
    assert len(merged_rates) == 1
    assert len(seen_calls) == 2

    monkeypatch.setattr(ptg2_serving, "_ptg2_manifest_id", lambda raw: f"patched:{raw}")
    assert scope._deduplicate_ptg2_manifest_ids(["abc", "abc"]) == ("patched:abc",)


@pytest.mark.asyncio
async def test_facade_function_and_page_limit_monkeypatches_propagate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Patching helper functions and page limits on api.ptg2_serving intercepts extracted calls."""

    async def is_fake_relation_available(_session, relation: str) -> bool:
        return relation.endswith(".provider_directory_address_corroboration")

    monkeypatch.setattr(ptg2_serving, "_is_relation_available", is_fake_relation_available)
    monkeypatch.setattr(ptg2_serving, "PTG2_SCHEMA", "alt_schema")
    assert await corroboration._ptg2_provider_directory_corroboration_table(object()) == (
        "alt_schema.provider_directory_address_corroboration"
    )

    page_lookups: list[tuple[int, ...]] = []

    async def unexpected_provider_pages(_session, _tables, keys):
        page_lookups.append(tuple(keys))
        return {}

    monkeypatch.setattr(ptg2_serving, "_PTG2_VERSION_THREE_PAGE_PROVIDER_SET_LIMIT", 0)
    monkeypatch.setattr(ptg2_serving, "_version_three_provider_pages_for_keys", unexpected_provider_pages)
    read_scope = await forward_rows._version_three_provider_filter_scope(
        object(),
        PTG2ServingTables(snapshot_id="snap-1"),
        (7,),
        None,
        [],
        descending=False,
    )
    assert read_scope.provider_pages_by_key is None
    assert page_lookups == []


def test_price_payload_retention_budget_releases_on_attr_spec_override_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Claimed hydration map bytes are released if an attribute-spec override raises."""

    budget = CandidateAuditDecodedRetentionBudget(maximum_bytes=1024)

    def fail_attr_specs():
        raise RuntimeError("broken attribute specs")

    monkeypatch.setattr(ptg2_serving, "_ptg2_price_atom_attr_specs", fail_attr_specs)
    with pytest.raises(RuntimeError, match="broken attribute specs"):
        prices._version_three_payloads_by_atom_key(
            {1: SimpleNamespace(negotiated_rate=10, attribute_keys=())},
            {},
            {},
            budget,
        )
    assert budget.retained_bytes == 0


class _FailingSession:
    def __init__(self, exc: Exception) -> None:
        self._exc = exc

    async def execute(self, *_args, **_kwargs):
        raise self._exc


def _assert_single_redacted_warning(
    records: list[logging.LogRecord],
    *,
    operation: str,
    error_type: str,
    forbidden_fragments: tuple[str, ...],
) -> None:
    assert len(records) == 1
    warning_record = records[0]
    assert warning_record.levelno == logging.WARNING
    assert warning_record.exc_info is None
    assert warning_record.exc_text is None
    assert f"operation={operation}" in warning_record.message
    assert f"error_type={error_type}" in warning_record.message
    for fragment in forbidden_fragments:
        assert fragment not in warning_record.message


@pytest.mark.asyncio
async def test_is_relation_available_logs_redacted_warning_and_preserves_contract(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Optional relation probe logs redacted exception type and re-raises ServiceUnavailable."""

    with caplog.at_level(logging.WARNING, logger=models.__name__):
        available = await models._is_relation_available(
            _FailingSession(RuntimeError("sensitive npi=1234567890 detail")),
            "ptg2.optional_table",
        )
    assert available is False
    _assert_single_redacted_warning(
        caplog.records,
        operation="is_relation_available",
        error_type="RuntimeError",
        forbidden_fragments=("1234567890", "sensitive", "optional_table"),
    )

    with pytest.raises(ServiceUnavailable):
        await models._is_relation_available(
            _FailingSession(ServiceUnavailable("db overloaded")),
            "ptg2.optional_table",
        )


@pytest.mark.asyncio
async def test_ptg2_table_columns_logs_redacted_warning_and_preserves_contract(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Optional column probe logs redacted exception type and honors facade override."""

    query_calls: list[str] = []

    async def fail_runtime(*_args, **_kwargs):
        query_calls.append("runtime")
        raise RuntimeError("sensitive column secret")

    monkeypatch.setattr(ptg2_serving, "_optional_ptg2_query", fail_runtime)
    with caplog.at_level(logging.WARNING, logger=contact.__name__):
        columns = await contact._ptg2_table_columns(object(), "ptg2.entity_address_unified")
    assert columns == frozenset()
    assert query_calls == ["runtime"]
    _assert_single_redacted_warning(
        caplog.records,
        operation="ptg2_table_columns",
        error_type="RuntimeError",
        forbidden_fragments=("sensitive", "secret", "entity_address_unified"),
    )

    async def fail_unavailable(*_args, **_kwargs):
        query_calls.append("unavailable")
        raise ServiceUnavailable("db busy")

    monkeypatch.setattr(ptg2_serving, "_optional_ptg2_query", fail_unavailable)
    with pytest.raises(ServiceUnavailable):
        await contact._ptg2_table_columns(object(), "ptg2.entity_address_unified")
    assert query_calls == ["runtime", "unavailable"]


@pytest.mark.asyncio
async def test_provider_directory_corroboration_logs_redacted_warning_and_preserves_contract(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Optional corroboration query logs redacted error type and honors facade override."""

    query_calls: list[str] = []

    async def fail_runtime(*_args, **_kwargs):
        query_calls.append("runtime")
        raise RuntimeError("sensitive payer token")

    monkeypatch.setattr(ptg2_serving, "_optional_ptg2_query", fail_runtime)
    with caplog.at_level(logging.WARNING, logger=corroboration.__name__):
        corroboration_rows = await corroboration._provider_directory_corroboration_by_key(
            object(),
            "ptg2.provider_directory_address_corroboration",
            [(1234567890, "00000000-0000-0000-0000-000000000001")],
            plan_id="plan-1",
            snapshot_id="snap-1",
            source_key="src-1",
        )
    assert corroboration_rows is None
    assert query_calls == ["runtime"]
    _assert_single_redacted_warning(
        caplog.records,
        operation="provider_directory_corroboration",
        error_type="RuntimeError",
        forbidden_fragments=("sensitive", "token", "1234567890", "plan-1"),
    )

    async def fail_unavailable(*_args, **_kwargs):
        query_calls.append("unavailable")
        raise ServiceUnavailable("db unavailable")

    monkeypatch.setattr(ptg2_serving, "_optional_ptg2_query", fail_unavailable)
    with pytest.raises(ServiceUnavailable):
        await corroboration._provider_directory_corroboration_by_key(
            object(),
            "ptg2.provider_directory_address_corroboration",
            [(1234567890, "00000000-0000-0000-0000-000000000001")],
            plan_id="plan-1",
            snapshot_id="snap-1",
            source_key="src-1",
        )
    assert query_calls == ["runtime", "unavailable"]
