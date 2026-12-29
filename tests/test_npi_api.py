# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import json
import types
from datetime import datetime, timezone
from unittest.mock import AsyncMock

import pytest
import sanic.exceptions

from api.endpoint import npi as npi_module
from api.endpoint.npi import npi_index_status
from tests.provider_profile_snapshot_test_support import (
    stub_provider_profile_snapshot as stub_provider_profile_snapshot,
)


@pytest.fixture(autouse=True)
def _stub_optional_metadata(monkeypatch):
    monkeypatch.setattr(npi_module, "_fetch_provider_directory_profile_map", AsyncMock(return_value={}))
    monkeypatch.setattr(npi_module, "_npi_canonical_publication_identity", AsyncMock(return_value=None))
    monkeypatch.setattr(
        npi_module, "_provider_directory_address_overlay_serving_identity", AsyncMock(return_value="offline")
    )


@pytest.fixture
def uhc_provider_directory_alias_fixture():
    endpoint_id = "pd_endpoint_uhc_public"
    canonical_api_base = "https://public.providerexpress.com/providerdirectory"
    source_ids = [f"pdfhir_uhc_{alias_number:02d}" for alias_number in range(31)]
    source_record_ids = [
        (f"provider_directory_fhir:practitioner_role:{source_id}:role-{alias_number:02d}:location-{alias_number:02d}")
        for alias_number, source_id in enumerate(source_ids)
    ]
    source_detail_map = {
        source_id: {
            "source": "provider_directory_fhir",
            "source_id": source_id,
            "endpoint_id": endpoint_id,
            "canonical_api_base": canonical_api_base,
            "org_name": f"UnitedHealthcare catalog alias {alias_number:02d}",
            "plan_name": f"Choice Plus catalog label {alias_number:02d}",
            "insurance_plan_refs": [],
            "network_refs": [],
        }
        for alias_number, source_id in enumerate(source_ids)
    }
    return {
        "endpoint_id": endpoint_id,
        "canonical_api_base": canonical_api_base,
        "source_ids": source_ids,
        "source_record_ids": source_record_ids,
        "source_detail_map": source_detail_map,
    }


@pytest.mark.asyncio
async def test_npi_index(monkeypatch):
    async def fake_counts():
        return 10, 5

    monkeypatch.setattr("api.endpoint.npi._compute_npi_counts", fake_counts)

    request = types.SimpleNamespace(app=types.SimpleNamespace(config={"RELEASE": "test", "ENVIRONMENT": "test"}))

    response = await npi_index_status(request)
    response_payload = json.loads(response.body)
    assert response_payload["product_count"] == 10
    assert response_payload["import_log_errors"] == 5


@pytest.mark.asyncio
async def test_get_npi_includes_other_names(monkeypatch):
    async def fake_build(_npi, **_kwargs):
        return {
            "npi": _npi,
            "taxonomy_list": [],
            "taxonomy_group_list": [],
            "address_list": [],
            "do_business_as": ["DBA"],
        }

    monkeypatch.setattr(npi_module, "_build_npi_details", fake_build)
    monkeypatch.setattr(
        npi_module,
        "_fetch_npi_location_candidates",
        AsyncMock(return_value=[]),
    )
    monkeypatch.setattr(
        npi_module,
        "_fetch_other_names",
        AsyncMock(
            return_value=[
                {
                    "npi": 1518379601,
                    "checksum": 1,
                    "other_provider_identifier": "ALT NAME",
                    "other_provider_identifier_type_code": "05",
                    "other_provider_identifier_state": None,
                    "other_provider_identifier_issuer": None,
                }
            ]
        ),
    )

    request = types.SimpleNamespace(args={})
    response = await npi_module.get_npi(request, "1518379601")
    response_payload = json.loads(response.body)
    assert "other_name_list" in response_payload
    assert response_payload["other_name_list"][0]["other_provider_identifier"] == "ALT NAME"
    assert response_payload["do_business_as"] == ["DBA"]


@pytest.mark.asyncio
async def test_get_npi_uses_other_names_for_dba(monkeypatch):
    async def fake_build(_npi, **_kwargs):
        return {
            "npi": _npi,
            "taxonomy_list": [],
            "taxonomy_group_list": [],
            "address_list": [],
            "do_business_as": [],
        }

    other_names = [
        {
            "other_provider_identifier": "Name One",
            "other_provider_identifier_type_code": "3",
            "other_provider_identifier_state": None,
            "other_provider_identifier_issuer": None,
        },
        {
            "other_provider_identifier": "Name Two",
            "other_provider_identifier_type_code": "3",
            "other_provider_identifier_state": None,
            "other_provider_identifier_issuer": None,
        },
        {
            "other_provider_identifier": "Ignore",
            "other_provider_identifier_type_code": "1",
            "other_provider_identifier_state": None,
            "other_provider_identifier_issuer": None,
        },
    ]

    monkeypatch.setattr(npi_module, "_build_npi_details", fake_build)
    monkeypatch.setattr(
        npi_module,
        "_fetch_npi_location_candidates",
        AsyncMock(return_value=[]),
    )
    monkeypatch.setattr(npi_module, "_fetch_other_names", AsyncMock(return_value=other_names))

    request = types.SimpleNamespace(args={})
    response = await npi_module.get_npi(request, "1518379601")
    response_payload = json.loads(response.body)
    assert response_payload["do_business_as"] == ["Name One", "Name Two"]
    assert response_payload["other_name_list"] == other_names


@pytest.mark.asyncio
async def test_fetch_other_names_deduplicates(monkeypatch):
    class FakeRow:
        def __init__(self, response_payload):
            self._payload = response_payload

        def to_json_dict(self):
            return dict(self._payload)

    class FakeResult:
        def __init__(self, rows):
            self._rows = rows

        def scalars(self):
            return self._rows

    other_name_rows = [
        FakeRow(
            {
                "npi": 1,
                "checksum": 123,
                "other_provider_identifier": "Name One",
                "other_provider_identifier_type_code": "3",
                "other_provider_identifier_state": None,
                "other_provider_identifier_issuer": None,
            }
        ),
        FakeRow(
            {
                "npi": 1,
                "checksum": 123,
                "other_provider_identifier": "Name One",
                "other_provider_identifier_type_code": "3",
                "other_provider_identifier_state": None,
                "other_provider_identifier_issuer": None,
            }
        ),
    ]

    fake_result = FakeResult(other_name_rows)
    monkeypatch.setattr(npi_module.db, "execute", AsyncMock(return_value=fake_result))

    other_names = await npi_module._fetch_other_names(1)
    assert other_names == [
        {
            "other_provider_identifier": "Name One",
            "other_provider_identifier_type_code": "3",
            "other_provider_identifier_state": None,
            "other_provider_identifier_issuer": None,
        }
    ]


@pytest.mark.asyncio
async def test_provider_directory_sources_collapse_uhc_aliases(
    monkeypatch,
    uhc_provider_directory_alias_fixture,
):
    alias_fixture = uhc_provider_directory_alias_fixture
    stable_source_record_ids = list(alias_fixture["source_record_ids"])
    provider_address_map = {
        "source_record_ids": list(stable_source_record_ids),
        "plans_network_array": [],
    }
    fetch_source_details = AsyncMock(return_value=alias_fixture["source_detail_map"])
    monkeypatch.setattr(
        npi_module,
        "_fetch_provider_directory_source_detail_map",
        fetch_source_details,
    )

    await npi_module._attach_provider_directory_source_details([provider_address_map])

    fetch_source_details.assert_awaited_once_with(alias_fixture["source_ids"], session=None)
    assert provider_address_map["source_record_ids"] == stable_source_record_ids
    assert provider_address_map["plans_network_array"] == []
    endpoint_sources = provider_address_map["provider_directory_sources"]
    assert len(endpoint_sources) == 1
    endpoint_provenance = endpoint_sources[0]
    assert endpoint_provenance["endpoint_id"] == alias_fixture["endpoint_id"]
    assert endpoint_provenance["catalog_aliases_verified"] is False
    assert [alias["source_id"] for alias in endpoint_provenance["catalog_aliases"]] == alias_fixture["source_ids"]
    assert set(endpoint_provenance) == {
        "source",
        "source_ids",
        "endpoint_id",
        "catalog_aliases_verified",
        "catalog_aliases",
    }


def test_provider_directory_legacy_aliases_group_by_canonical_base():
    canonical_api_base = "https://legacy.example/fhir/"
    source_detail_map = {
        source_id: {
            "source_id": source_id,
            "endpoint_id": None,
            "canonical_api_base": canonical_api_base,
            "org_name": "Legacy catalog organization",
            "plan_name": plan_name,
        }
        for source_id, plan_name in (
            ("pdfhir_legacy_a", "Legacy label A"),
            ("pdfhir_legacy_b", "Legacy label B"),
        )
    }

    endpoint_sources = npi_module._provider_directory_endpoint_provenance(
        list(source_detail_map),
        source_detail_map,
    )

    assert len(endpoint_sources) == 1
    assert "endpoint_id" not in endpoint_sources[0]
    assert "canonical_api_base" not in endpoint_sources[0]
    assert len(endpoint_sources[0]["catalog_aliases"]) == 2


def test_provider_directory_owner_source_expands_all_endpoint_aliases(
    uhc_provider_directory_alias_fixture,
):
    alias_fixture = uhc_provider_directory_alias_fixture

    endpoint_sources = npi_module._provider_directory_endpoint_provenance(
        [alias_fixture["source_ids"][0]],
        alias_fixture["source_detail_map"],
    )

    assert len(endpoint_sources) == 1
    assert [alias["source_id"] for alias in endpoint_sources[0]["catalog_aliases"]] == alias_fixture["source_ids"]


@pytest.mark.asyncio
async def test_provider_directory_source_fetch_keeps_endpoint_identity(monkeypatch):
    class SourceDetailResult:
        def all(self):
            return [
                {
                    "source_id": "pdfhir_uhc_00",
                    "endpoint_id": "pd_endpoint_uhc_public",
                    "canonical_api_base": "https://public.providerexpress.com/providerdirectory",
                    "org_name": "UnitedHealthcare catalog alias",
                    "plan_name": "Choice Plus catalog label",
                }
            ]

    execute_source_query = AsyncMock(return_value=SourceDetailResult())
    monkeypatch.setattr(npi_module, "_is_table_available", AsyncMock(return_value=True))
    monkeypatch.setattr(npi_module, "_execute_stmt", execute_source_query)

    source_details = await npi_module._fetch_provider_directory_source_detail_map(["pdfhir_uhc_00"])

    assert source_details["pdfhir_uhc_00"]["endpoint_id"] == "pd_endpoint_uhc_public"
    assert source_details["pdfhir_uhc_00"]["canonical_api_base"] == (
        "https://public.providerexpress.com/providerdirectory"
    )
    source_query = execute_source_query.await_args.args[0]
    selected_column_names = {column.name for column in source_query.selected_columns}
    assert {"endpoint_id", "canonical_api_base"} <= selected_column_names


@pytest.mark.asyncio
async def test_provider_directory_overlay_fetch_projects_coordinates(monkeypatch):
    captured_sql_statements: list[str] = []

    class FakeResult:
        def all(self):
            return []

    async def fake_execute(stmt, **_kwargs):
        captured_sql_statements.append(str(stmt))
        return FakeResult()

    monkeypatch.setattr(npi_module, "_is_table_available", AsyncMock(return_value=True))
    monkeypatch.setattr(npi_module, "_table_columns", AsyncMock(return_value={"lat", "long"}))
    monkeypatch.setattr(npi_module, "_execute_stmt", fake_execute)

    rows = await npi_module._fetch_provider_directory_address_overlay(1588616783)

    assert rows == []
    assert "lat,\n            long," in captured_sql_statements[0]
    assert "address_precision, lat, long" in captured_sql_statements[0]
    assert "mrf.provider_directory_source AS source" in captured_sql_statements[0]
    assert "source.canonical_api_base" in captured_sql_statements[0]


@pytest.mark.asyncio
async def test_provider_directory_overlay_qualifies_only_official_uhc_addresses(
    monkeypatch,
):
    """Keep non-UHC payload shape exact while marking official-file candidates."""
    uhc_address_by_field = {
        "type": "practice",
        "first_line": "1 Main St",
        "source_record_ids": [
            f"provider_directory_fhir:organization_address:{npi_module.UHC_PROVIDER_FILE_SOURCE_ID}:facility-1:1"
        ],
    }
    non_uhc_address_by_field = {
        "type": "practice",
        "first_line": "2 Main St",
        "source_record_ids": ["provider_directory_fhir:organization_address:pdfhir_example:facility-2:1"],
    }

    class FakeResult:
        def all(self):
            return [uhc_address_by_field, non_uhc_address_by_field]

    monkeypatch.setattr(
        npi_module,
        "_is_table_available",
        AsyncMock(return_value=True),
    )
    monkeypatch.setattr(
        npi_module,
        "_table_columns",
        AsyncMock(return_value={"lat", "long"}),
    )
    monkeypatch.setattr(
        npi_module,
        "_execute_stmt",
        AsyncMock(return_value=FakeResult()),
    )

    overlay_address_list = await npi_module._fetch_provider_directory_address_overlay(1000000491)

    assert overlay_address_list[0] == {
        **uhc_address_by_field,
        "address_status": "payer_directory_candidate",
    }
    assert overlay_address_list[1] == non_uhc_address_by_field
    assert "address_status" not in non_uhc_address_by_field


@pytest.mark.asyncio
async def test_provider_directory_overlay_fails_closed_without_visibility_tables(
    monkeypatch,
):
    captured_sql_statements: list[str] = []

    class FakeResult:
        def all(self):
            return []

    async def is_fake_table_present(table_name, **_kwargs):
        return table_name == npi_module.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE

    async def fake_execute(stmt, **_kwargs):
        captured_sql_statements.append(str(stmt))
        return FakeResult()

    monkeypatch.setattr(npi_module, "_is_table_available", is_fake_table_present)
    monkeypatch.setattr(npi_module, "_table_columns", AsyncMock(return_value=set()))
    monkeypatch.setattr(npi_module, "_execute_stmt", fake_execute)

    rows = await npi_module._fetch_provider_directory_address_overlay(1588616783)

    assert rows == []
    assert captured_sql_statements == []


@pytest.mark.asyncio
async def test_provider_directory_overlay_fetch_tolerates_old_overlay_schema(monkeypatch):
    captured_sql_statements: list[str] = []

    class FakeResult:
        def all(self):
            return []

    async def fake_execute(stmt, **_kwargs):
        captured_sql_statements.append(str(stmt))
        return FakeResult()

    monkeypatch.setattr(npi_module, "_is_table_available", AsyncMock(return_value=True))
    monkeypatch.setattr(npi_module, "_table_columns", AsyncMock(return_value=set()))
    monkeypatch.setattr(npi_module, "_execute_stmt", fake_execute)

    rows = await npi_module._fetch_provider_directory_address_overlay(1588616783)

    assert rows == []
    assert "NULL::numeric AS lat" in captured_sql_statements[0]
    assert "NULL::numeric AS long" in captured_sql_statements[0]
    assert "address_precision, lat, long" not in captured_sql_statements[0]


def test_provider_directory_overlay_keeps_old_current_dataset_during_replacement():
    sql = npi_module._provider_directory_overlay_query_sql({"lat", "long"})

    assert "dataset.is_current IS TRUE" in sql
    assert "dataset.status = 'published'" in sql
    assert "dataset.published_at IS NOT NULL" in sql
    assert "dataset.superseded_at IS NULL" in sql
    assert "HAVING COUNT(*) = 1" in sql
    assert "COALESCE(dataset.acquisition_root_run_id, dataset.import_run_id)" in sql
    assert "resource.dataset_id = dataset.dataset_id" in sql
    assert "JOIN LATERAL" in sql
    assert "WHERE overlay.npi = ANY(:npis)" in sql
    assert "resource.resource_type = overlay.resource_type" in sql
    assert "resource.resource_id = overlay.resource_id" in sql
    assert "dataset.run_id = overlay.last_seen_run_id" in sql
    assert "dataset.published_at" in sql
    assert "entity_address_result_generation" not in sql
    assert "ORDER BY dataset.created_at" not in sql


def test_provider_directory_overlay_excludes_datasets_superseded_by_unified_generation():
    sql = npi_module._provider_directory_overlay_query_sql(
        {"lat", "long"},
        exclude_superseded_by_unified=True,
    )

    eligible_datasets, remainder = sql.split("visible_current_datasets AS MATERIALIZED (", 1)[1].split(
        "), matched_overlays AS MATERIALIZED (", 1
    )
    matched_overlays, visible_overlay = remainder.split("), visible_overlay AS MATERIALIZED (", 1)

    assert "FROM mrf.entity_address_result_generation AS unified_gen" in eligible_datasets
    assert "unified_gen.singleton IS TRUE" in eligible_datasets
    assert "unified_gen.published_at IS NOT NULL" in eligible_datasets
    assert "(dataset.published_at AT TIME ZONE 'UTC') <= unified_gen.published_at" in eligible_datasets
    assert "EXISTS (SELECT 1 FROM visible_current_datasets)" in matched_overlays
    assert "JOIN visible_current_datasets AS dataset" in visible_overlay
    assert "entity_address_result_generation" not in visible_overlay


@pytest.mark.asyncio
async def test_provider_directory_overlay_fetch_applies_unified_watermark_when_serving_unified(monkeypatch):
    captured_sql_statements: list[str] = []

    class FakeResult:
        def all(self):
            return []

    async def fake_table_columns(table_name, **_kwargs):
        if table_name == "entity_address_result_generation":
            return {"singleton", "published_at"}
        return {"lat", "long"}

    async def fake_execute(stmt, **_kwargs):
        captured_sql_statements.append(str(stmt))
        return FakeResult()

    monkeypatch.setenv(npi_module.ADDRESS_SERVING_SOURCE_ENV, npi_module.ADDRESS_SERVING_SOURCE_UNIFIED)
    monkeypatch.setattr(npi_module, "_is_table_available", AsyncMock(return_value=True))
    monkeypatch.setattr(npi_module, "_table_columns", fake_table_columns)
    monkeypatch.setattr(npi_module, "_execute_stmt", fake_execute)

    await npi_module._fetch_provider_directory_address_overlay(1234567890)
    assert "entity_address_result_generation AS unified_gen" in captured_sql_statements[0]

    captured_sql_statements.clear()
    monkeypatch.setenv(npi_module.ADDRESS_SERVING_SOURCE_ENV, npi_module.ADDRESS_SERVING_SOURCE_LEGACY)
    await npi_module._fetch_provider_directory_address_overlay(1234567890)
    assert "entity_address_result_generation" not in captured_sql_statements[0]


@pytest.mark.asyncio
@pytest.mark.parametrize("fenced,uncertain", [(True, False), (False, False), (True, True)])
async def test_overlay_source_probe_uses_latest_confirmed_publication(monkeypatch, fenced, uncertain):
    oldest = datetime(2026, 2, 1)
    latest = datetime(2026, 2, 2)
    editions = (
        types.SimpleNamespace(header={"published_at": latest}),
        types.SimpleNamespace(header={"published_at": oldest.replace(tzinfo=timezone.utc) if uncertain else oldest}),
    )
    execute = AsyncMock(return_value=types.SimpleNamespace(all=lambda: []))
    monkeypatch.setattr(npi_module, "_is_table_available", AsyncMock(return_value=True))
    monkeypatch.setattr(npi_module, "_table_columns", AsyncMock(return_value=set()))
    monkeypatch.setattr(npi_module, "_should_exclude_superseded_overlay_datasets", AsyncMock(return_value=fenced))
    monkeypatch.setattr(npi_module, "_named_directory_editions", AsyncMock(return_value=editions))
    monkeypatch.setattr(npi_module, "_execute_stmt", execute)
    assert await npi_module._fetch_provider_directory_address_overlay_map([42], session=object()) == {}
    execute.assert_awaited_once()
    sql = str(execute.await_args.args[0])
    assert "SELECT DISTINCT source_id" in sql
    guarded = fenced and not uncertain
    assert ("entity_address_result_generation" in sql) is guarded
    assert execute.await_args.kwargs["params"].get("latest_named") == (latest if guarded else None)


def test_merge_duplicate_address_preserves_date_added_and_last_seen_at():
    base_by_field = {
        "address_key": "00000000-0000-0000-0000-000000000001",
        "address_sources": ["provider_directory_fhir"],
        "date_added": None,
        "last_seen_at": None,
    }
    duplicate_by_field = {
        "address_key": "00000000-0000-0000-0000-000000000001",
        "address_sources": ["nppes", "provider_directory_fhir"],
        "date_added": "2026-05-01",
        "last_seen_at": "2026-11-30 00:00:00",
    }
    npi_module._merge_duplicate_address(base_by_field, duplicate_by_field)
    assert base_by_field["date_added"] == "2026-05-01"
    assert base_by_field["last_seen_at"] == "2026-11-30 00:00:00"


def test_validate_section_filters_requires_classification_or_codes():
    with pytest.raises(sanic.exceptions.InvalidUsage):
        npi_module._validate_section_filters("Individual", None, None)


def test_validate_section_filters_allows_with_codes_or_classification():
    npi_module._validate_section_filters("Individual", "Clinic/Center", None)
    npi_module._validate_section_filters("Individual", None, ["261Q00000X"])
