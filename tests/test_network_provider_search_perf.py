# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for network-scoped provider list search performance and timeout prevention."""

from __future__ import annotations

import types
from contextlib import asynccontextmanager
from typing import Any, cast
from unittest.mock import AsyncMock

import pytest

from api import network_address_scope as scope_module
from api import provider_list_sql as list_sql_module
from api.endpoint import npi as npi_module
from api.endpoint.npi import get_all
from tests.test_network_provider_only_offices import _compact_manifest, _po_scope
from tests.test_npi_all_names_like import RecordingConnection


def _bind_recording_list_conn(monkeypatch, conn: RecordingConnection, address_sql: str) -> None:
    @asynccontextmanager
    async def _record_sql(*_args, **_kwargs):
        yield conn

    monkeypatch.setattr(npi_module, "_provider_list_connection", _record_sql)
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value=address_sql))


def _v2_manifest(*, with_provider_facts: bool = True):
    manifest = _compact_manifest()
    object.__setattr__(manifest.compact_layout, "_slice_contract_version", 2)
    object.__setattr__(manifest.compact_layout, "_network_search", True)
    object.__setattr__(manifest.compact_layout, "_has_dict_network_ids", True)
    if with_provider_facts:
        object.__setattr__(manifest.compact_layout, "_geo_search_has_provider_facts", True)
    return manifest


def test_combined_plain_page_orders_geo_keys_with_pushdowns():
    """Verify combined-PO v2 compact office selection sorts keys by NPI and pushes selective filters."""
    mixed = _po_scope(office_ids=(2108,), pure_po_ids=(), mixed_ids=(2108,), is_factored=True)
    manifest = _v2_manifest(with_provider_facts=True)
    with scope_module.network_address_read_scope(manifest, (2108,), provider_only=mixed) as scope:
        disc_rel = scope_module.scoped_discovery_address_relation_sql()
        city_state_plan = list_sql_module._provider_plain_network_page(
            scope,
            {"state": "IL", "city": "CHICAGO"},
            ["c.type IN ('primary', 'secondary', 'practice', 'site')", "state_name = :state", "city_name = :city"],
            "mrf",
            10,
            is_plain=True,
            address_source=(f"{disc_rel} as c", True),
        )
        assert city_state_plan is not None
        bound_keys, _fallback, wrap_fn, _hydration = city_state_plan
        assert bound_keys is not None
        assert "g.state_name = :state" in bound_keys
        assert "g.city_name = :city" in bound_keys
        assert "ORDER BY effective_npi ASC" in bound_keys
        assert "total <= 500000" in bound_keys
        page_sql = wrap_fn("ignored")
        assert "SELECT DISTINCT _ok.effective_npi AS npi FROM _po_off_keys _ok WHERE EXISTS (" in page_sql
        assert "c.location_key = _ok.location_key" in page_sql
        assert "OFFSET 0)" in page_sql

        tax_plan = list_sql_module._provider_plain_network_page(
            scope,
            {"codes": ["207Q00000X"], "primary_only": True},
            ["c.type IN ('primary', 'secondary', 'practice', 'site')"],
            "mrf",
            10,
            is_plain=True,
            address_source=(f"{disc_rel} as c", True),
        )
        assert tax_plan is not None and tax_plan[0] is not None
        assert "g.primary_taxonomy_array &&" in tax_plan[0]
        assert "total <= 500000" in tax_plan[0]

        org_plan = list_sql_module._provider_plain_network_page(
            scope,
            {"entity_type_code": 2},
            ["c.type IN ('primary', 'secondary', 'practice', 'site')"],
            "mrf",
            10,
            is_plain=True,
            address_source=(f"{disc_rel} as c", True),
        )
        assert org_plan is not None and org_plan[0] is not None
        assert "g.entity_type_code = :entity_type_code" in org_plan[0]
        assert "total <= 500000" in org_plan[0]
        assert "_po_off_prefix_page" not in org_plan[2]("ignored")


def test_combined_plain_page_skips_provider_facts_pushdown_when_unavailable():
    """Verify network_geo_search pushdown falls back to taxonomy_array and omits entity_type_code without v3 facts."""
    mixed = _po_scope(office_ids=(2108,), pure_po_ids=(), mixed_ids=(2108,), is_factored=True)
    manifest = _v2_manifest(with_provider_facts=False)
    with scope_module.network_address_read_scope(manifest, (2108,), provider_only=mixed) as scope:
        disc_rel = scope_module.scoped_discovery_address_relation_sql()
        plan = list_sql_module._provider_plain_network_page(
            scope,
            {"codes": ["207Q00000X"], "primary_only": True, "entity_type_code": 2},
            ["c.type IN ('primary')"],
            "mrf",
            10,
            is_plain=True,
            address_source=(f"{disc_rel} as c", True),
        )
        assert plan is not None and plan[0] is not None
        assert "g.taxonomy_array &&" in plan[0]
        assert "g.primary_taxonomy_array" not in plan[0]
        assert "g.entity_type_code" not in plan[0]


@pytest.mark.asyncio
@pytest.mark.parametrize("order_by", ["npi", "relevance"])
async def test_combined_po_name_search_bounds_office_and_po_arms(monkeypatch, order_by: str):
    """Verify combined-PO name searches intersect filtered_npi with network_geo_search and PO evidence."""
    conn = RecordingConnection()
    mixed = _po_scope(office_ids=(2108,), pure_po_ids=(), mixed_ids=(2108,), is_factored=True)
    manifest = _v2_manifest(with_provider_facts=True)

    with scope_module.network_address_read_scope(manifest, (2108,), provider_only=mixed):
        ordinary = scope_module.scoped_address_relation_sql("mrf.entity_address_unified")
        _bind_recording_list_conn(monkeypatch, conn, ordinary)
        await cast(Any, get_all)(
            types.SimpleNamespace(args={"limit": "5", "start": "0", "q": "smith", "state": "WY", "order_by": order_by})
        )

    page_sql = next(sql for sql, _params in conn.sql_calls if "page_npis AS" in sql)
    page_section, hydration_section = page_sql.split("sub_s AS (", 1)
    assert "_net_name_bound AS MATERIALIZED" in page_section
    assert "_net_name_off_keys AS MATERIALIZED" in page_section
    assert "_net_name_compact" in page_section and "_net_name_large" in page_section
    assert "g.state_name = :state" in page_section
    assert '"network_provider_only_evidence" AS _po_ev' in page_section
    assert "_po_combined_name_page" in page_section
    assert "pn.npi" in hydration_section
    if order_by == "relevance":
        assert "relevance_score DESC, npi ASC" in page_section
    else:
        assert "ORDER BY npi ASC" in page_section


@pytest.mark.asyncio
async def test_pure_office_name_search_uses_bounded_lookup_paging(monkeypatch):
    """Verify pure-office name searches use bounded network paging and location_lookup hydration."""
    conn = RecordingConnection()
    manifest = _v2_manifest(with_provider_facts=True)

    with scope_module.network_address_read_scope(manifest, (1200248,)):
        ordinary = scope_module.scoped_address_relation_sql("mrf.entity_address_unified")
        _bind_recording_list_conn(monkeypatch, conn, ordinary)
        await cast(Any, get_all)(types.SimpleNamespace(args={"limit": "5", "start": "0", "q": "smith"}))

    page_sql = next(sql for sql, _params in conn.sql_calls if "page_npis AS" in sql)
    page_section, hydration_section = page_sql.split("sub_s AS (", 1)
    assert "_net_name_bound AS MATERIALIZED" in page_section
    assert "_net_name_compact" in page_section and "_net_name_large" in page_section
    assert "network_office_dict" in page_section
    assert "network_office_dict" in hydration_section


@pytest.mark.asyncio
async def test_get_all_pure_po_name_search_intersects_evidence_before_address_probe(monkeypatch):
    """Verify pure-PO name searches join provider-only evidence before probing addresses."""
    conn = RecordingConnection()
    pure_po = _po_scope(office_ids=(), pure_po_ids=(6502,), mixed_ids=(), is_factored=True)
    manifest = _v2_manifest(with_provider_facts=True)

    with scope_module.network_address_read_scope(manifest, (6502,), provider_only=pure_po):
        ordinary = scope_module.scoped_address_relation_sql("mrf.entity_address_unified")
        _bind_recording_list_conn(monkeypatch, conn, ordinary)
        await cast(Any, get_all)(types.SimpleNamespace(args={"limit": "5", "start": "0", "q": "smith", "state": "WY"}))

    page_sql = next(sql for sql, _params in conn.sql_calls if "page_npis AS" in sql)
    page_section = page_sql.split("sub_s AS (", 1)[0]
    assert '"network_provider_only_evidence" AS _po_ev' in page_section
    assert "JOIN filtered_npi AS fn" in page_section
    assert "_net_name_page" in page_section


@pytest.mark.asyncio
async def test_get_all_network_entity_type_only_avoids_filtered_npi_materialization(monkeypatch):
    """Verify standalone entity_type_code on network reads stays out of filtered_npi and uses ordered paging."""
    conn = RecordingConnection()
    mixed = _po_scope(office_ids=(2108,), pure_po_ids=(), mixed_ids=(2108,), is_factored=True)
    manifest = _v2_manifest(with_provider_facts=True)

    with scope_module.network_address_read_scope(manifest, (2108,), provider_only=mixed):
        ordinary = scope_module.scoped_address_relation_sql("mrf.entity_address_unified")
        _bind_recording_list_conn(monkeypatch, conn, ordinary)
        await cast(Any, get_all)(
            types.SimpleNamespace(args={"limit": "5", "start": "0", "entity_type_code": "2", "state": "IL"})
        )

    page_sql = next(sql for sql, _params in conn.sql_calls if "page_npis AS" in sql)
    assert "filtered_npi AS MATERIALIZED" not in page_sql
    assert "entity_type_provider.entity_type_code = :entity_type_code" in page_sql
    assert "g.entity_type_code = :entity_type_code" in page_sql
    assert "_po_off_keys AS MATERIALIZED" in page_sql


@pytest.mark.asyncio
async def test_hydrate_unified_page_locations_uses_indexed_lookup_for_combined_network(monkeypatch):
    """Verify page location_key hydration uses location_lookup=True instead of scanning network_geo_search."""
    from api.npi.list_providers_query import _location_hydration_relation_sql

    mixed = _po_scope(office_ids=(2108,), pure_po_ids=(), mixed_ids=(2108,), is_factored=True)
    manifest = _v2_manifest(with_provider_facts=True)
    with scope_module.network_address_read_scope(manifest, (2108,), provider_only=mixed) as scope:
        ordinary_rel = scope_module.scoped_discovery_address_relation_sql(location_lookup=False)
        ctx: Any = types.SimpleNamespace(network_scope=scope)
        state: Any = types.SimpleNamespace(address_table_sql=ordinary_rel, has_page_inferred=True)
        resolved = _location_hydration_relation_sql(ctx, state)
        assert resolved == scope_module.scoped_discovery_address_relation_sql(location_lookup=True)
        assert "network_office_dict" in resolved
