# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Focused unit tests for plan-first search, batch fast-path, detail scope, and custom-import score fields."""

from __future__ import annotations

from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sanic.exceptions import InvalidUsage, NotFound

from api import custom_import_provider_batch as import_batch
from api import custom_import_provider_geo as import_geo
from api import custom_import_provider_http as import_http
from api import provider_batch
from api import provider_collection_network_contract as collection_contract
from api.endpoint import npi as npi_module
from tests import test_custom_import_read_http as import_fixtures
from tests.test_npi_all_names_like import FakeAcquire, RecordingConnection

_RELEASE_ID = "hprelease_" + "2" * 26


@pytest.mark.asyncio
async def test_get_all_state_taxonomy_plan_release_stages_plan_first(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))
    plan_sql = "SELECT npi FROM mrf.ptg2_v4_npi_scope WHERE snapshot_key = ANY(:plan_scope_snapshot_keys_0)"
    monkeypatch.setattr(
        npi_module,
        "_plan_release_npi_scope",
        AsyncMock(return_value=(plan_sql, {"plan_scope_snapshot_keys_0": [802, 803]})),
    )

    await npi_module.get_all(
        SimpleNamespace(
            args={
                "plan_release_id": _RELEASE_ID,
                "state": "FL",
                "codes": "207Q00000X",
                "primary_only": "true",
                "include_total": "true",
                "limit": "25",
                "start": "0",
            }
        )
    )

    page_sql = next(sql for sql, _params in conn.sql_calls if "page_npis AS" in sql)
    count_sql = next(sql for sql, _params in conn.sql_calls if "SELECT COUNT(*)" in sql)
    assert "plan_members AS MATERIALIZED" in page_sql
    assert "FROM (SELECT npi FROM plan_members ORDER BY npi OFFSET 0) AS pm" in page_sql
    assert "FROM mrf.npi_taxonomy AS provider_taxonomy" in page_sql
    assert "provider_taxonomy.healthcare_provider_taxonomy_code IN (:page_provider_taxonomy_code_0)" in page_sql
    assert page_sql.count(plan_sql) == 1
    assert "plan_members AS MATERIALIZED" in count_sql
    assert "provider_taxonomy.healthcare_provider_taxonomy_code IN (:count_provider_taxonomy_code_0)" in count_sql


@pytest.mark.asyncio
async def test_batch_eligible_npis_plan_only_uses_direct_membership_query(monkeypatch):
    list_mock = AsyncMock(side_effect=AssertionError("plan-only batch must not invoke full list_providers"))
    monkeypatch.setattr(npi_module, "list_providers", list_mock)
    monkeypatch.setattr(npi_module, "current_network_address_scope", lambda: None)
    monkeypatch.setattr(
        npi_module,
        "_plan_release_npi_scope",
        AsyncMock(
            return_value=(
                "SELECT npi FROM mrf.ptg2_v4_npi_scope WHERE snapshot_key = ANY(:plan_scope_snapshot_keys_0)",
                {"plan_scope_snapshot_keys_0": [800]},
            )
        ),
    )
    executed_queries = []

    class _Session:
        async def execute(self, statement, params=None):
            executed_queries.append((str(statement), dict(params or {})))
            return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: [1000000004, 1000000012]))

    args = provider_batch.parse_native_batch_query({"plan_release_id": _RELEASE_ID, "min_address_score": "0"})
    selected = await provider_batch._batch_eligible_npis(
        SimpleNamespace(),
        args,
        None,
        [1000000004, 1000000012, 1000000020],
        [1000000004, 1000000012, 1000000020],
        _Session(),
    )

    assert selected == [1000000004, 1000000012]
    assert list_mock.await_count == 0
    assert len(executed_queries) == 1
    assert "WHERE npi = ANY(:batch_plan_npis)" in executed_queries[0][0]
    assert executed_queries[0][1]["plan_scope_snapshot_keys_0"] == [800]


@pytest.mark.asyncio
async def test_read_npi_detail_enforces_plan_release_membership_and_private_cache(monkeypatch):
    @asynccontextmanager
    async def snapshot(_database, _schema, *, include_detail=False):
        assert include_detail is True
        yield SimpleNamespace(info={})

    monkeypatch.setattr(npi_module, "provider_profile_read_snapshot", snapshot)
    monkeypatch.setattr(npi_module, "current_network_address_scope", lambda: None)
    monkeypatch.setattr(npi_module, "_named_directory_editions", AsyncMock(return_value=()))
    monkeypatch.setattr(
        npi_module,
        "_plan_release_npi_scope",
        AsyncMock(
            return_value=(
                "SELECT npi FROM mrf.ptg2_v4_npi_scope WHERE snapshot_key = ANY(:plan_scope_snapshot_keys_0)",
                {"plan_scope_snapshot_keys_0": [800]},
            )
        ),
    )

    # Out-of-network NPI raises 404.
    monkeypatch.setattr(npi_module, "_execute_stmt", AsyncMock(return_value=SimpleNamespace(scalar=lambda: False)))
    with pytest.raises(NotFound):
        await npi_module.read_npi_detail(
            SimpleNamespace(args={"plan_release_id": _RELEASE_ID, "include_profile": "false"}),
            "1000000020",
        )

    # Combining plan_release_id with canonical network scope raises 400.
    monkeypatch.setattr(npi_module, "current_network_address_scope", lambda: SimpleNamespace(network_ids=(1,)))
    with pytest.raises(InvalidUsage, match="cannot be combined"):
        await npi_module.read_npi_detail(
            SimpleNamespace(args={"plan_release_id": _RELEASE_ID}),
            "1000000004",
        )


def test_custom_import_parsers_accept_min_and_strict_address_score():
    geo_args = import_geo._parse_geo_native_query(
        {"lat": "25.76", "long": "-80.19", "radius": "10", "limit": "5", "min_address_score": "0"}
    )
    assert geo_args.get("min_address_score") == "0"

    list_args = import_http._parse_native_query(
        {"state": "FL", "min_address_score": "0", "strict_address_score": "false"}
    )
    assert list_args.get("min_address_score") == "0"
    assert list_args.get("strict_address_score") == "false"

    batch_query = collection_contract.parse_managed_collection_query(
        {
            "kind": "batch",
            "native_query": {"min_address_score": "0", "strict_address_score": "false"},
            "native_batch": {
                "npis": ["1000000004"],
                "address_limit": 5,
                "address_offset": 0,
                "include_sources": False,
                "include_evidence": False,
                "min_address_score": 0,
                "strict_address_score": False,
            },
        }
    )
    assert batch_query.native_batch is not None
    assert batch_query.native_batch.document()["min_address_score"] == 0
    assert batch_query.native_batch.document()["strict_address_score"] is False

    raw_batch = import_batch.transport._canonical_json_bytes(
        {
            "target": import_fixtures._TARGET,
            "native_query": {"min_address_score": "0", "strict_address_score": "false"},
            "context": [],
            "filters": [],
            "order": None,
            "require_match": True,
            "include_filter": False,
            "native_batch": {
                "npis": ["1000000004"],
                "address_limit": 5,
                "address_offset": 0,
                "include_sources": False,
                "include_evidence": False,
                "min_address_score": 0,
                "strict_address_score": False,
            },
        }
    )
    parsed = import_batch._parse_batch_request(raw_batch)
    assert parsed.native_batch["min_address_score"] == 0
    assert parsed.native_batch["strict_address_score"] is False
