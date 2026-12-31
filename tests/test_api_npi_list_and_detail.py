# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for list_providers, read_npi_detail, enrichment, and hydration decomposition."""

from __future__ import annotations

import ast
import importlib
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import sanic.exceptions

from api.endpoint import npi as npi_endpoint
from api.npi import (
    detail_geocode,
    detail_handler,
    detail_hydration,
    enrichment,
    list_providers_counts,
    list_providers_handler,
    list_providers_query,
    list_providers_request,
    list_providers_sql,
)


def _dummy_request(args: dict[str, Any] | None = None) -> SimpleNamespace:
    return SimpleNamespace(
        args=args if args is not None else {},
        query_string="",
        ctx=SimpleNamespace(),
        app=SimpleNamespace(config={}),
    )


def test_list_and_detail_modules_import_and_match_reexports() -> None:
    module_names = (
        "api.npi.enrichment",
        "api.npi.detail_hydration",
        "api.npi.detail_geocode",
        "api.npi.detail_handler",
        "api.npi.list_providers_request",
        "api.npi.list_providers_counts",
        "api.npi.list_providers_sql",
        "api.npi.list_providers_query",
        "api.npi.list_providers_handler",
    )
    for module_name in module_names:
        assert importlib.import_module(module_name) is not None

    assert npi_endpoint.PROVIDER_ENRICHMENT_SUMMARY_COLUMNS is enrichment.PROVIDER_ENRICHMENT_SUMMARY_COLUMNS
    assert npi_endpoint._fetch_provider_enrichment_detail is enrichment._fetch_provider_enrichment_detail
    assert npi_endpoint._fetch_provider_enrichment_summary_map is enrichment._fetch_provider_enrichment_summary_map
    assert npi_endpoint._fetch_ffs_summary_overrides is enrichment._fetch_ffs_summary_overrides
    assert npi_endpoint.NPI_LOCATION_CANDIDATE_COLUMNS is detail_hydration.NPI_LOCATION_CANDIDATE_COLUMNS
    assert npi_endpoint._build_npi_details is detail_hydration._build_npi_details
    assert npi_endpoint._build_npi_identity_details_map is detail_hydration._build_npi_identity_details_map
    assert npi_endpoint._fetch_npi_location_candidates is detail_hydration._fetch_npi_location_candidates
    assert npi_endpoint._fetch_npi_address_rows is detail_hydration._fetch_npi_address_rows
    assert npi_endpoint._hydrate_selected_provider_locations is detail_hydration._hydrate_selected_provider_locations
    assert npi_endpoint._fetch_other_names is detail_hydration._fetch_other_names
    assert callable(detail_geocode.update_detail_address)
    assert callable(detail_handler.run_read_npi_detail)
    assert callable(list_providers_request.parse_list_providers_context)
    assert callable(list_providers_counts.get_count)
    assert callable(list_providers_sql.assemble_page_sql_plan)
    assert callable(list_providers_query.get_results)
    assert callable(list_providers_handler.run_list_providers)


def test_list_providers_and_read_npi_detail_openapi_metadata() -> None:
    list_params = getattr(npi_endpoint.list_providers, "__openapi_query_params__", ())
    detail_params = getattr(npi_endpoint.read_npi_detail, "__openapi_query_params__", ())
    assert len(list_params) == 51
    assert {
        "q",
        "order_by",
        "codes",
        "plan_network",
        "procedure_codes",
        "medication_codes",
        "view",
        "include_telehealth",
    } <= set(list_params)
    assert len(detail_params) == 24
    assert {
        "address_grouping",
        "address_limit",
        "address_offset",
        "sync_geocode",
        "extra_info",
        "view",
        "include_telehealth",
    } <= set(detail_params)
    get_all_handler: Any = npi_endpoint.get_all
    assert get_all_handler is npi_endpoint.list_providers
    assert get_all_handler.__name__ == "get_all"


@pytest.mark.asyncio
async def test_list_providers_validation_order_and_guardrails(monkeypatch: pytest.MonkeyPatch) -> None:
    list_handler: Any = npi_endpoint.list_providers

    def _fail_session(_request: Any) -> Any:
        raise AssertionError("request session must not be opened before import argument validation")

    monkeypatch.setattr(npi_endpoint, "_request_session", _fail_session)
    with pytest.raises(sanic.exceptions.InvalidUsage, match="arguments are invalid"):
        await list_handler(_dummy_request(), import_context=object())

    monkeypatch.setattr(npi_endpoint, "_request_session", lambda _request: None)
    with pytest.raises(sanic.exceptions.InvalidUsage, match="order_by must be one of"):
        await list_handler(_dummy_request({"order_by": "distance"}))
    with pytest.raises(sanic.exceptions.InvalidUsage, match="order_by=relevance requires q"):
        await list_handler(_dummy_request({"order_by": "relevance"}))
    with pytest.raises(sanic.exceptions.InvalidUsage, match="view must be one of"):
        await list_handler(_dummy_request({"view": "invalid"}))
    with pytest.raises(sanic.exceptions.InvalidUsage, match="zip_code and postal_code must match"):
        await list_handler(_dummy_request({"zip_code": "10001", "postal_code": "90210"}))
    with pytest.raises(sanic.exceptions.InvalidUsage, match="provider_sex_code cannot be combined"):
        await list_handler(_dummy_request({"entity_type_code": "2", "provider_sex_code": "F"}))


@pytest.mark.asyncio
async def test_read_npi_detail_validates_grouping_limits_and_keys() -> None:
    with pytest.raises(sanic.exceptions.InvalidUsage, match="address_grouping must be one of"):
        await npi_endpoint.read_npi_detail(_dummy_request({"address_grouping": "building"}), 1234567890)
    with pytest.raises(sanic.exceptions.InvalidUsage, match="premise grouping"):
        await npi_endpoint.read_npi_detail(
            _dummy_request({"address_grouping": "premise", "address_limit": "all"}),
            1234567890,
        )
    with pytest.raises(sanic.exceptions.InvalidUsage, match="not supported with premise grouping"):
        await npi_endpoint.read_npi_detail(
            _dummy_request({"address_grouping": "premise", "address_key": "00000000-0000-0000-0000-000000000001"}),
            1234567890,
        )


@pytest.mark.asyncio
async def test_enrichment_and_hydration_delegate_through_npi_endpoint_monkeypatches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen_tables: list[str] = []

    async def _is_fake_table_available(table_name: str, *, session: Any = None) -> bool:
        seen_tables.append(table_name)
        return False

    monkeypatch.setattr(npi_endpoint, "_is_table_available", _is_fake_table_available)
    summary_map = await enrichment._fetch_provider_enrichment_summary_map([1234567890])
    assert summary_map == {}
    assert seen_tables == [npi_endpoint.ProviderEnrichmentSummary.__tablename__]

    async def _fake_candidates_map(npis: Any, **_kwargs: Any) -> dict[int, list[dict[str, Any]]]:
        return {int(npis[0]): [{"address_key": "k-1"}]}

    monkeypatch.setattr(npi_endpoint, "_fetch_npi_location_candidates_map", _fake_candidates_map)
    assert await detail_hydration._fetch_npi_location_candidates(1234567890) == [{"address_key": "k-1"}]

    async def _fake_other_names_map(npis: Any, **_kwargs: Any) -> dict[int, list[dict[str, Any]]]:
        return {int(npis[0]): [{"other_provider_identifier": "ACME CLINIC"}]}

    monkeypatch.setattr(npi_endpoint, "_fetch_other_names_map", _fake_other_names_map)
    assert await detail_hydration._fetch_other_names(1234567890) == [{"other_provider_identifier": "ACME CLINIC"}]


def test_list_fuzzy_hydration_source_and_detail_env_helpers(monkeypatch: pytest.MonkeyPatch) -> None:
    assert (
        npi_endpoint._list_fuzzy_hydration_source(
            "filtered_npi JOIN mrf.entity_address_unified AS c", None, "b.npi > 0", "mrf.entity_address_unified"
        )
        == "mrf.entity_address_unified as c"
    )
    assert (
        npi_endpoint._list_fuzzy_hydration_source(
            "scoped_source", ("keys", None, None, "scoped_source"), "b.npi > 0", "mrf.entity_address_unified"
        )
        == "scoped_source"
    )
    monkeypatch.setenv("HLTHPRT_ADDRESS_ARCHIVE_TABLE", "address_archive_custom")
    assert npi_endpoint._configured_address_archive_table() == "address_archive_custom"
    monkeypatch.setenv("HLTHPRT_NPI_DETAIL_SYNC_GEOCODE", "1")
    monkeypatch.setenv("HLTHPRT_NPI_DETAIL_LOOKUP_STORED_GEOCODE", "1")
    assert npi_endpoint._is_detail_sync_geocode_enabled() is True
    assert npi_endpoint._is_detail_stored_geocode_enabled() is True


@pytest.mark.asyncio
async def test_read_npi_detail_validation_precedence() -> None:
    with pytest.raises(sanic.exceptions.InvalidUsage, match="view must be one of"):
        await npi_endpoint.read_npi_detail(_dummy_request({"view": "invalid"}), "not-an-int")
    with pytest.raises(sanic.exceptions.InvalidUsage, match="min_address_sources"):
        await npi_endpoint.read_npi_detail(
            _dummy_request({"min_address_sources": "-1", "min_address_score": "-1"}),
            "not-an-int",
        )
    with pytest.raises(sanic.exceptions.InvalidUsage, match="view must be one of"):
        await npi_endpoint.read_npi_detail(
            _dummy_request({"view": "invalid", "address_grouping": "building"}),
            1234567890,
        )


@pytest.mark.asyncio
async def test_list_providers_validation_precedence_and_no_early_db_reads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    list_handler: Any = npi_endpoint.list_providers

    def _fail_session(_request: Any) -> Any:
        raise AssertionError("request session must not be opened before min_address_sources validation")

    monkeypatch.setattr(npi_endpoint, "_request_session", _fail_session)
    with pytest.raises(sanic.exceptions.InvalidUsage, match="min_address_sources"):
        await list_providers_handler.run_list_providers(
            _dummy_request({"min_address_sources": "-1", "min_address_score": "-1"})
        )

    async def _fail_db_call(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("DB lookup must not run before scalar query argument validation")

    monkeypatch.setattr(npi_endpoint, "_request_session", lambda _request: None)
    monkeypatch.setattr(npi_endpoint, "_resolve_filter_year", _fail_db_call)
    monkeypatch.setattr(npi_endpoint, "_resolve_internal_filter_codes", _fail_db_call)
    monkeypatch.setattr(npi_endpoint, "_resolve_npi_filter_capabilities", _fail_db_call)
    with pytest.raises(sanic.exceptions.InvalidUsage, match="primary_only"):
        await list_handler(_dummy_request({"procedure_codes": "99213", "primary_only": "maybe"}))
    with pytest.raises(sanic.exceptions.InvalidUsage):
        await list_handler(_dummy_request({"procedure_codes": "99213", "plan_release_id": "1", "plan_id": "2"}))
    with pytest.raises(sanic.exceptions.InvalidUsage, match="address_key"):
        await list_handler(_dummy_request({"address_key": "bad-key", "entity_type_code": "9"}))


def test_enrichment_and_list_handler_monkeypatch_seams(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(npi_endpoint, "_unique_non_empty", lambda values: [f"patched:{v}" for v in values if v])
    override = enrichment._default_ffs_summary_override([{"enrollment_id": "E1", "pecos_asct_cntl_id": "P1"}])
    assert override["ffs_enrollment_ids"] == ["patched:E1"]
    assert override["ffs_pecos_asct_cntl_ids"] == ["patched:P1"]

    captured_calls: list[tuple[Any, dict[str, Any]]] = []
    monkeypatch.setattr(
        npi_endpoint,
        "response",
        SimpleNamespace(
            json=lambda payload, **kwargs: captured_calls.append((payload, kwargs)) or {"patched": payload}
        ),
    )
    fake_ctx: Any = SimpleNamespace(
        is_count_only=False,
        response_format=None,
        pagination=SimpleNamespace(page=1, limit=10, offset=0),
    )
    payload_result = list_providers_handler._unresolved_code_filter_response(fake_ctx)
    assert "patched" in payload_result
    assert len(captured_calls) == 1


def _collect_parser_query_arg_keys(module_path: Path, arg_names: set[str]) -> set[str]:
    tree = ast.parse(module_path.read_text(encoding="utf-8"))
    keys: set[str] = set()
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)):
            continue
        if node.func.attr not in {"get", "getlist"} or not node.args:
            continue
        if not (isinstance(node.func.value, ast.Name) and node.func.value.id in arg_names):
            continue
        first_arg = node.args[0]
        if isinstance(first_arg, ast.Constant) and isinstance(first_arg.value, str):
            keys.add(first_arg.value)
        elif isinstance(first_arg, ast.Attribute) and first_arg.attr == "PUBLIC_ADDRESS_SITE_KEY":
            keys.add(npi_endpoint.PUBLIC_ADDRESS_SITE_KEY)
    return keys


def test_extracted_list_and_detail_parsers_match_openapi_query_params() -> None:
    repo_root = Path(__file__).resolve().parent.parent
    list_parser_keys = _collect_parser_query_arg_keys(
        repo_root / "api" / "npi" / "list_providers_request.py",
        {"args"},
    )
    detail_parser_keys = _collect_parser_query_arg_keys(
        repo_root / "api" / "npi" / "detail_handler.py",
        {"detail_args"},
    )
    declared_list_params = set(getattr(npi_endpoint.list_providers, "__openapi_query_params__", ()))
    declared_detail_params = set(getattr(npi_endpoint.read_npi_detail, "__openapi_query_params__", ()))
    assert list_parser_keys <= declared_list_params
    assert detail_parser_keys <= declared_detail_params
