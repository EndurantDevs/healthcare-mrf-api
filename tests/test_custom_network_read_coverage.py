# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Branch and edge-case coverage for custom-network read scope, catalog, stats, and provider endpoints."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from sanic.exceptions import Forbidden, InvalidUsage, NotFound, SanicException, ServiceUnavailable
from sqlalchemy import DATE, SMALLINT, BigInteger, Boolean, DateTime, Float, Integer, Numeric, String
from sqlalchemy.dialects.postgresql import ARRAY as PG_ARRAY
from sqlalchemy.dialects.postgresql import UUID as PG_UUID

from api import custom_network_catalog_read as catalog_read
from api import custom_network_read_scope as read_scope
from api.custom_network_read_scope import (
    CUSTOM_CLIENT_ID_HEADER,
    CUSTOM_NETWORK_ADDRESS_SCORE,
    CUSTOM_REVISION_HEADER,
    CUSTOM_VERSIONS_HEADER,
    CustomGeoBranchContext,
    CustomGeoBranchHooks,
    CustomLocationFilter,
    CustomNetworkReadScope,
    CustomProvidersQuery,
    PinnedCustomNetwork,
    _attach_custom_db_prefilter,
    _build_custom_csv_geo_branch,
    _fetch_all_rows,
    _fetch_one_val,
    _format_custom_location_row,
    _is_custom_networks_readable,
    _manifest_base_relation,
    _parse_client_revision_header,
    _parse_pinned_versions_header,
    _resolve_custom_index_flags,
    _select_custom_bbox_prefilter,
    _select_custom_evidence_prefilter,
    _typed_null_sql_for_sa_column,
    _validate_client_id_header,
    build_custom_geo_branches,
    current_unfiltered_custom_scope,
    custom_csv_projected_relation_sql,
    custom_list_address_relation_sql,
    custom_network_parameters,
    custom_public_base_address_relation_sql,
    extract_custom_network_headers,
    fetch_custom_catalog_items,
    fetch_custom_member_npis,
    fetch_custom_network_stats_items,
    fetch_custom_npi_locations_map,
    fetch_custom_npi_memberships_map,
    format_custom_fhir_catalog_items,
    matched_custom_network_ids_for_npi,
    merge_custom_locations_with_score_floor,
    merge_membership_maps,
    read_custom_network_providers,
    reset_unfiltered_custom_scope,
    resolve_custom_network_read_scope,
    set_unfiltered_custom_scope,
)
from api.endpoint import network_catalog as catalog_endpoint
from api.endpoint import network_providers as providers_endpoint
from api.network_provider_only_npi import (
    PO_FALLBACK_ROW_FLAG,
    _augment_custom_csv_addresses,
    _augment_custom_db_addresses,
    _merge_custom_db_rows,
)
from api.network_provider_read import NetworkProviderNotFound, NetworkProviderReadError
from api.provider_detail_network_metadata import (
    _merge_custom_projected_memberships,
    _read_standard_projected_memberships,
)
from api.provider_geo_sql import NearbySqlQuery, _combined_eligible_geo_cte
from process.registry_network_catalog_read import RegistryNetworkCatalogError


@dataclass(frozen=True)
class _StatsSelector:
    network_ids: tuple[int, ...]
    include_states: bool = True
    include_specialties: bool = False
    include_state_specialties: bool = False
    state_codes: tuple[str, ...] = ()


@dataclass(frozen=True)
class _MembershipSelector:
    npi: str
    network_ids: tuple[int, ...]
    office_only: bool = False


def _make_pinned(
    network_id: int = 1500000001,
    version: int = 2,
    address_mode: str = "db_plus_csv",
    member_count: int = 50,
    location_count: int = 10,
    display_name: str = "Alpha Network",
) -> PinnedCustomNetwork:
    """Build a synthetic pinned custom network record."""
    return PinnedCustomNetwork(
        network_id=network_id,
        version=version,
        address_mode=address_mode,
        member_count=member_count,
        location_count=location_count,
        display_name=display_name,
    )


def _make_scope(
    *,
    selected: tuple[PinnedCustomNetwork, ...] = (),
    unfiltered: tuple[PinnedCustomNetwork, ...] = (),
    custom_schema: str | None = None,
    custom_table: str | None = None,
    has_inferred_npi: bool = True,
    has_bbox_indexes: bool = True,
    has_npi_score_index: bool = True,
    has_npi_index: bool = True,
) -> CustomNetworkReadScope:
    """Build a synthetic CustomNetworkReadScope for unit tests."""
    return CustomNetworkReadScope(
        client_id="client-alpha",
        client_revision=4,
        selected_networks=selected,
        unfiltered_networks=unfiltered,
        base_schema="serving_gen1",
        base_table="entity_address_base",
        custom_schema=custom_schema,
        custom_table=custom_table,
        has_inferred_npi=has_inferred_npi,
        has_bbox_indexes=has_bbox_indexes,
        has_npi_score_index=has_npi_score_index,
        has_npi_index=has_npi_index,
    )


def _make_nearby_query(**overrides: Any) -> NearbySqlQuery:
    """Build a minimal NearbySqlQuery with optional overrides."""
    defaults: dict[str, Any] = {
        "taxonomy_conditions": "",
        "extra_clause": "",
        "ilike_clause": "",
        "use_taxonomy_filter": False,
        "primary_only": False,
        "address_table_sql": "pub_rel",
        "geo_precision_clause": "",
        "geo_type_clause": "AND a.type IN ('primary', 'secondary', 'practice', 'site')",
    }
    defaults.update(overrides)
    return NearbySqlQuery(**defaults)


def _make_geo_context(**overrides) -> CustomGeoBranchContext:
    """Build a default CustomGeoBranchContext with optional overrides."""
    defaults = {
        "base_extra_filters": [],
        "base_plan_pos": 4,
        "provider_search": None,
        "minimum": 0,
        "min_score": 45,
        "score_explicit": True,
        "in_lat": 37.7749,
        "in_long": -122.4194,
        "radius": 10.0,
        "ilike_clause": "",
        "taxonomy_conditions": "",
        "use_taxonomy_filter": False,
        "primary_only": False,
        "use_resolved_taxonomy_arrays": False,
        "name_has_trigram": False,
        "unified_cols": {"global_logit", "confidence_score"},
        "claims_scope": None,
    }
    defaults.update(overrides)
    return CustomGeoBranchContext(**defaults)


def _make_geo_hooks() -> CustomGeoBranchHooks:
    """Build stub hooks for testing custom nearby SQL branch builders."""

    async def _append_scores(filters, _ctx, _cols):
        filters.append("a.confidence_score >= 45")

    def _build_nearby(
        taxonomy_conditions,
        extra_clause,
        ilike_clause,
        *,
        use_taxonomy_filter,
        primary_only,
        address_table_sql,
        geo_precision_clause,
        provider_search,
    ):
        return _make_nearby_query(
            taxonomy_conditions=taxonomy_conditions,
            extra_clause=extra_clause,
            ilike_clause=ilike_clause,
            use_taxonomy_filter=use_taxonomy_filter,
            primary_only=primary_only,
            address_table_sql=address_table_sql,
            geo_precision_clause=geo_precision_clause,
        )

    return CustomGeoBranchHooks(
        score_ctx_cls=lambda **kw: SimpleNamespace(**kw),
        append_scores=_append_scores,
        build_nearby_query=_build_nearby,
        exact_geo_precision=lambda _rel: "\n AND a.lat IS NOT NULL",
    )


class _StubSessionResult:
    """Minimal SQLAlchemy result shim for scalar and mapping queries."""

    def __init__(self, *, scalar_val=None, mapped_rows=()):
        self._scalar_val = scalar_val
        self._mapped_rows = list(mapped_rows)

    def scalar(self):
        """Return configured scalar output."""
        return self._scalar_val

    def mappings(self):
        """Return object providing .all() over configured mapping rows."""
        return SimpleNamespace(all=lambda: list(self._mapped_rows))


class _AsyncSessionStub:
    """SQLAlchemy-like session fake supporting execute() only."""

    def __init__(self, handler):
        self._handler = handler
        self.recorded_queries: list[tuple[str, dict]] = []

    async def execute(self, statement, params=None):
        """Record named SQL and delegate to handler."""
        sql_text = str(statement)
        bound = dict(params or {})
        self.recorded_queries.append((sql_text, bound))
        return self._handler(sql_text, bound)


class _MultiHeaders:
    """Header mapping stub implementing get() and getall()."""

    def __init__(self, multi_map: dict[str, list[str]]):
        self._multi_map = multi_map

    def get(self, key: str, default=None):
        """Return first header entry or default."""
        entries = self._multi_map.get(key)
        return entries[0] if entries else default

    def getall(self, key: str, default=None):
        """Return all values for header key."""
        return list(self._multi_map.get(key, default or []))


class _ScriptedDriver:
    """Asyncpg-style driver stub recording queries and returning scripted replies."""

    def __init__(
        self,
        *,
        readable: object = True,
        fetch_handler=None,
        fetchval_handler=None,
        fetchrow_handler=None,
        fail_inferred: bool = False,
    ):
        self.readable = readable
        self._fetch_handler = fetch_handler
        self._fetchval_handler = fetchval_handler
        self._fetchrow_handler = fetchrow_handler
        self._fail_inferred = fail_inferred
        self.recorded_sqls: list[str] = []

    async def fetchval(self, sql: str, *args):
        """Handle probe and scalar queries."""
        self.recorded_sqls.append(sql)
        if "to_regclass" in sql:
            if isinstance(self.readable, Exception):
                raise self.readable
            return self.readable
        if "information_schema.columns" in sql:
            if self._fail_inferred:
                raise RuntimeError("catalog lookup failed")
            return False
        if self._fetchval_handler is not None:
            return self._fetchval_handler(sql, args)
        return None

    async def fetchrow(self, sql: str, *args):
        """Handle single-row capability queries."""
        self.recorded_sqls.append(sql)
        if self._fetchrow_handler is not None:
            return self._fetchrow_handler(sql, args)
        return {"has_bbox": True, "has_npi_score": True, "has_npi": True}

    async def fetch(self, sql: str, *args):
        """Handle multi-row queries."""
        self.recorded_sqls.append(sql)
        if self._fetch_handler is not None:
            return self._fetch_handler(sql, args)
        return []


def _stats_scripted_driver(aware_ts: datetime) -> _ScriptedDriver:
    """Build a driver returning scripted custom-network stats and state rows."""

    def _handle_fetch(sql: str, _args):
        if "custom_network_version" in sql:
            return [
                {
                    "network_id": 1500000001,
                    "active_version": 2,
                    "updated_at": aware_ts,
                    "member_count": 10,
                    "location_count": 8,
                    "type1_count": 6,
                    "type2_count": 5,
                    "office_npi_count": 7,
                },
                {
                    "network_id": 1500000002,
                    "active_version": None,
                    "updated_at": None,
                    "member_count": 0,
                    "location_count": 0,
                    "type1_count": 0,
                    "type2_count": 0,
                    "office_npi_count": 0,
                },
            ]
        return [
            {
                "network_id": 1500000001,
                "state_code": "CA",
                "office_npi_count": 5,
                "individual_npi_count": 3,
                "organization_npi_count": 2,
                "unique_address_count": 4,
                "unique_location_count": 5,
                "zip5_count": 3,
            },
            {
                "network_id": 1500000001,
                "state_code": "NY",
                "office_npi_count": 3,
                "individual_npi_count": 2,
                "organization_npi_count": 1,
                "unique_address_count": 2,
                "unique_location_count": 3,
                "zip5_count": 2,
            },
        ]

    return _ScriptedDriver(fetch_handler=_handle_fetch)


# ---------------------------------------------------------------------------
# 1. PinnedCustomNetwork, CustomNetworkReadScope, headers, manifest, drivers
# ---------------------------------------------------------------------------


def test_pinned_network_and_scope_properties():
    """Validate PinnedCustomNetwork bounds and CustomNetworkReadScope derived properties."""
    with pytest.raises(ValueError, match="custom_network_id_invalid"):
        _make_pinned(network_id=1500000000)
    with pytest.raises(ValueError, match="custom_network_version_invalid"):
        _make_pinned(version=-1)
    with pytest.raises(ValueError, match="custom_network_address_mode_invalid"):
        _make_pinned(address_mode="unsupported")

    active_net = _make_pinned(network_id=1500000001, version=2)
    inactive_net = _make_pinned(network_id=1500000002, version=0, location_count=0)
    unfiltered_scope = _make_scope(
        unfiltered=(active_net, inactive_net),
        custom_schema="serving_gen1",
        custom_table="custom_shadow",
        has_inferred_npi=False,
    )
    assert unfiltered_scope.custom_shadow_relation_sql == 'ONLY "serving_gen1"."custom_shadow"'
    assert unfiltered_scope.effective_npi_expr("a") == "a.npi"
    assert unfiltered_scope.is_unfiltered_owner is True
    assert unfiltered_scope.effective_networks == (active_net, inactive_net)
    assert unfiltered_scope.active_effective == (active_net,)
    assert unfiltered_scope.custom_ids == ()

    selected_scope = _make_scope(selected=(active_net,))
    assert selected_scope.custom_ids == (1500000001,)
    assert selected_scope.effective_networks == (active_net,)
    assert selected_scope.is_unfiltered_owner is False

    token = set_unfiltered_custom_scope(unfiltered_scope)
    try:
        assert current_unfiltered_custom_scope() is unfiltered_scope
    finally:
        reset_unfiltered_custom_scope(token)
    assert current_unfiltered_custom_scope() is None


def test_header_validation_and_extraction_errors():
    """Exercise every validation failure path for custom-network request headers."""
    assert _validate_client_id_header(None) is None
    bad_clients: tuple[Any, ...] = ("", " spaced", "x" * 65, "bad\x01id", 123)
    for bad_client in bad_clients:
        with pytest.raises(ValueError, match="custom_network_client_id_invalid"):
            _validate_client_id_header(bad_client)

    assert _parse_pinned_versions_header(None) is None
    too_many_tokens = ",".join(f"{1500000001 + idx}:1" for idx in range(101))
    bad_version_headers = (
        "",
        "x" * 4097,
        "1500000001",
        "1500000001:1:db_plus_csv:extra",
        "abc:1",
        "1500000001:01",
        "100:1",
        "1500000001:1,1500000001:2",
        "1500000001:1:bad_mode",
        too_many_tokens,
    )
    for bad_versions in bad_version_headers:
        with pytest.raises(ValueError, match="custom_network_versions_invalid"):
            _parse_pinned_versions_header(bad_versions)

    assert _parse_client_revision_header(None) is None
    for bad_rev in ("abc", "01", str(9_223_372_036_854_775_808)):
        with pytest.raises(ValueError, match="custom_network_revision_invalid"):
            _parse_client_revision_header(bad_rev)

    assert extract_custom_network_headers(SimpleNamespace(headers=None)) == (None, None, None)
    dup_req = SimpleNamespace(headers=_MultiHeaders({CUSTOM_CLIENT_ID_HEADER: ["a", "b"]}))
    with pytest.raises(ValueError, match="duplicate_custom_network_header"):
        extract_custom_network_headers(dup_req)

    valid_req = SimpleNamespace(
        headers=_MultiHeaders(
            {
                CUSTOM_CLIENT_ID_HEADER: ["client-alpha"],
                CUSTOM_VERSIONS_HEADER: ["1500000001:2:db_plus_csv"],
                CUSTOM_REVISION_HEADER: ["7"],
            }
        )
    )
    assert extract_custom_network_headers(valid_req) == ("client-alpha", ((1500000001, 2, "db_plus_csv"),), 7)


def test_manifest_base_relation_fallbacks(monkeypatch):
    """Cover None, compact_layout, and legacy flat manifest relation extraction."""
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "custom_env_schema")
    assert _manifest_base_relation(None) == ("custom_env_schema", "entity_address_unified", None, None)

    flat_manifest = SimpleNamespace(schema_name="serving_flat", compact_layout=None)
    assert _manifest_base_relation(flat_manifest) == ("serving_flat", "entity_address_unified", None, None)

    compact_manifest = SimpleNamespace(
        compact_layout=SimpleNamespace(
            base=SimpleNamespace(schema_name="s_base", table_name="t_base"),
            custom=SimpleNamespace(schema_name="s_cust", table_name="t_cust"),
        )
    )
    assert _manifest_base_relation(compact_manifest) == ("s_base", "t_base", "s_cust", "t_cust")


@pytest.mark.asyncio
async def test_driver_probe_and_sqlalchemy_fetch_adapters():
    """Cover asyncpg, SQLAlchemy session, stub-without-fetch, and error paths."""
    stub_only_fetchval = SimpleNamespace(fetchval=AsyncMock(return_value=True))
    assert await _is_custom_networks_readable(stub_only_fetchval) is False

    err_driver = _ScriptedDriver(readable=RuntimeError("db down"))
    assert await _is_custom_networks_readable(err_driver) is False

    sa_session = _AsyncSessionStub(
        lambda sql, _params: (
            _StubSessionResult(scalar_val=True)
            if "to_regclass" in sql
            else _StubSessionResult(scalar_val=42, mapped_rows=[{"network_id": 1500000001}])
        )
    )
    assert await _is_custom_networks_readable(sa_session) is True
    fetched_rows = await _fetch_all_rows(sa_session, "SELECT $1::integer[] AS ids", [1500000001])
    assert fetched_rows == [{"network_id": 1500000001}]
    assert await _fetch_one_val(sa_session, "SELECT $1::bigint", 1000000004) == 42

    sa_false = _AsyncSessionStub(lambda _sql, _params: _StubSessionResult(scalar_val=1))
    assert await _is_custom_networks_readable(sa_false) is False


@pytest.mark.asyncio
async def test_resolve_scope_unreadable_and_pinned_conflicts(monkeypatch):
    """Cover unreadable schema guards and pinned-version mismatch/conflict paths."""
    assert await resolve_custom_network_read_scope(_ScriptedDriver(), None, client_id=None) is None
    unreadable = _ScriptedDriver(readable=False)
    with pytest.raises(ServiceUnavailable):
        await resolve_custom_network_read_scope(
            unreadable, None, client_id="client-alpha", requested_custom_ids=[1500000001]
        )
    assert await resolve_custom_network_read_scope(unreadable, None, client_id="client-alpha", unfiltered=True) is None

    net_entry = {
        "network_id": 1500000001,
        "owner_client_id": "client-alpha",
        "display_name": "Alpha",
        "address_mode": "db_plus_csv",
        "active_version": 2,
        "archived": False,
        "member_count": 5,
        "location_count": 3,
    }
    monkeypatch.setattr(
        "api.network_provider_only_scope._resolve_po_base_index_capabilities",
        AsyncMock(return_value=(True, True, True)),
    )
    driver = _ScriptedDriver(
        fetchval_handler=lambda _sql, _args: 9,
        fetch_handler=lambda _sql, _args: [net_entry],
        fail_inferred=True,
    )
    with pytest.raises(InvalidUsage):
        await resolve_custom_network_read_scope(
            driver,
            None,
            client_id="client-alpha",
            requested_custom_ids=[1500000001],
            pinned_versions=((1500000002, 2, "db_plus_csv"),),
        )
    with pytest.raises(SanicException) as mode_conflict:
        await resolve_custom_network_read_scope(
            driver,
            None,
            client_id="client-alpha",
            requested_custom_ids=[1500000001],
            pinned_versions=((1500000001, 2, "csv_only"),),
        )
    assert mode_conflict.value.status_code == 409


@pytest.mark.asyncio
async def test_resolve_scope_unfiltered_and_index_flags(monkeypatch):
    """Cover pinned match, unfiltered owner discovery, and index-flag fallback."""
    net_entry = {
        "network_id": 1500000001,
        "owner_client_id": "client-alpha",
        "display_name": "Alpha",
        "address_mode": "db_plus_csv",
        "active_version": 2,
        "archived": False,
        "member_count": 5,
        "location_count": 3,
    }
    monkeypatch.setattr(
        "api.network_provider_only_scope._resolve_po_base_index_capabilities",
        AsyncMock(return_value=(True, True, True)),
    )
    driver = _ScriptedDriver(
        fetchval_handler=lambda _sql, _args: 9,
        fetch_handler=lambda _sql, _args: [net_entry],
        fail_inferred=True,
    )
    pinned_ok = await resolve_custom_network_read_scope(
        driver,
        None,
        client_id="client-alpha",
        requested_custom_ids=[1500000001],
        pinned_versions=((1500000001, 2, "db_plus_csv"),),
    )
    assert pinned_ok is not None and pinned_ok.has_inferred_npi is True

    empty_driver = _ScriptedDriver(fetchval_handler=lambda _sql, _args: 1, fetch_handler=lambda _s, _a: [])
    assert (
        await resolve_custom_network_read_scope(empty_driver, None, client_id="client-alpha", unfiltered=True) is None
    )

    unfiltered_ok = await resolve_custom_network_read_scope(driver, None, client_id="client-alpha", unfiltered=True)
    assert unfiltered_ok is not None and unfiltered_ok.is_unfiltered_owner is True
    assert await _resolve_custom_index_flags(SimpleNamespace(), "mrf", "tbl", has_selected=False) == (
        True,
        False,
        False,
        False,
        False,
    )


# ---------------------------------------------------------------------------
# 2. SQL builders, typed NULL helper, geo prefilters, location/membership maps
# ---------------------------------------------------------------------------


def test_typed_null_sql_and_relation_builders():
    """Cover every SQLAlchemy column type branch and list/base/csv relation builders."""
    expected_type_pairs = [
        (PG_ARRAY(Integer()), "ARRAY[]::integer[]"),
        (PG_ARRAY(String()), "ARRAY[]::character varying[]"),
        (PG_UUID(), "NULL::uuid"),
        (Boolean(), "NULL::boolean"),
        (BigInteger(), "NULL::bigint"),
        (SMALLINT(), "NULL::smallint"),
        (Integer(), "NULL::integer"),
        (Float(), "NULL::double precision"),
        (Numeric(10, 2), "NULL::numeric(10,2)"),
        (Numeric(), "NULL::numeric"),
        (DATE(), "NULL::date"),
        (DateTime(), "NULL::timestamp without time zone"),
        (String(), "NULL::character varying"),
    ]
    for sa_type, expected_sql in expected_type_pairs:
        assert _typed_null_sql_for_sa_column(SimpleNamespace(type=sa_type)) == expected_sql

    assert custom_network_parameters(None) == {}
    assert custom_network_parameters(_make_scope(unfiltered=(_make_pinned(),))) == {}

    shadowed_scope = _make_scope(selected=(_make_pinned(),), custom_schema="serving_gen1", custom_table="shadow_custom")
    no_canon_sql = custom_public_base_address_relation_sql(shadowed_scope, columns=("npi", "address_key"))
    assert "canonical_network_ids" not in no_canon_sql and "shadow_custom" in no_canon_sql

    csv_custom_cols = custom_csv_projected_relation_sql(columns=("npi", "mystery_col"), include_geog=True)
    assert '"geog"' in csv_custom_cols and 'NULL::character varying AS "mystery_col"' in csv_custom_cols

    empty_wrap = SimpleNamespace(
        custom_scope=_make_scope(selected=(_make_pinned(version=0, location_count=0),)),
        standard_network_ids=(),
    )
    assert "WHERE FALSE" in custom_list_address_relation_sql(empty_wrap, None)

    csv_wrap = SimpleNamespace(
        custom_scope=_make_scope(selected=(_make_pinned(address_mode="csv_only", location_count=3),)),
        standard_network_ids=(),
    )
    csv_only_sql = custom_list_address_relation_sql(csv_wrap, None, has_inferred_npi=False)
    assert "UNION ALL" not in csv_only_sql and "_ccsv" in csv_only_sql

    db_wrap = SimpleNamespace(
        custom_scope=_make_scope(selected=(_make_pinned(address_mode="db_plus_csv", location_count=0),)),
        standard_network_ids=(42,),
    )
    db_only_sql = custom_list_address_relation_sql(db_wrap, "(SELECT * FROM std)", has_inferred_npi=False)
    assert "UNION ALL" in db_only_sql and "_cdb.npi" in db_only_sql


def test_custom_evidence_and_bbox_prefilters():
    """Cover evidence and bbox prefilter selection thresholds and score predicates."""
    large_net = _make_pinned(member_count=20_000, location_count=0)
    large_scope = _make_scope(selected=(large_net,), has_bbox_indexes=True)
    ctx_base = _make_geo_context()
    assert _select_custom_evidence_prefilter(large_scope, ctx_base, "a.npi") is None

    npi_only_scope = _make_scope(selected=(_make_pinned(),), has_npi_score_index=False, has_npi_index=True)
    ev_npi = _select_custom_evidence_prefilter(npi_only_scope, ctx_base, "a.npi")
    assert ev_npi is not None and ev_npi.npi_lookup_predicate_sql == "a.npi = _pk.npi"

    no_idx_scope = _make_scope(selected=(_make_pinned(),), has_npi_score_index=False, has_npi_index=False)
    assert _select_custom_evidence_prefilter(no_idx_scope, ctx_base, "a.npi") is None

    no_bbox_scope = _make_scope(selected=(large_net,), has_bbox_indexes=False)
    assert _select_custom_bbox_prefilter(no_bbox_scope, ctx_base) is None
    assert _select_custom_bbox_prefilter(large_scope, _make_geo_context(radius=50.0)) is None
    assert (
        _select_custom_bbox_prefilter(large_scope, _make_geo_context(in_lat=0.0, in_long=179.99, radius=20.0)) is None
    )

    bbox_explicit = _select_custom_bbox_prefilter(large_scope, _make_geo_context(min_score=50, score_explicit=True))
    assert bbox_explicit is not None and bbox_explicit.confidence_predicate_sql == "b.confidence_score >= 50"

    bbox_implicit = _select_custom_bbox_prefilter(large_scope, _make_geo_context(min_score=50, score_explicit=False))
    assert bbox_implicit is not None and "IS NULL OR" in (bbox_implicit.confidence_predicate_sql or "")

    bbox_no_score = _select_custom_bbox_prefilter(large_scope, _make_geo_context(min_score=0, score_explicit=False))
    assert bbox_no_score is not None and bbox_no_score.confidence_predicate_sql is None

    bbox_no_logit = _select_custom_bbox_prefilter(
        large_scope, _make_geo_context(min_score=50, score_explicit=False, unified_cols=set())
    )
    assert bbox_no_logit is not None and bbox_no_logit.confidence_predicate_sql is None


@pytest.mark.asyncio
async def test_custom_geo_branch_attachments_and_builders():
    """Cover _attach_custom_db_prefilter, _build_custom_csv_geo_branch, and build_custom_geo_branches."""
    hooks = _make_geo_hooks()
    ctx_base = _make_geo_context()
    assert await build_custom_geo_branches(SimpleNamespace(custom_scope=None), ctx_base, hooks) == ()

    large_net = _make_pinned(member_count=20_000, location_count=0)
    large_scope = _make_scope(selected=(large_net,), has_bbox_indexes=True)
    no_bbox_scope = _make_scope(selected=(large_net,), has_bbox_indexes=False)

    base_q = _make_nearby_query(extra_clause="\n          AND PROBE")
    search_q = _make_nearby_query(search_table_sql="search_tbl")
    assert _attach_custom_db_prefilter(search_q, large_scope, ctx_base, "a.npi", "PROBE") is search_q
    attached_bbox = _attach_custom_db_prefilter(base_q, large_scope, ctx_base, "a.npi", "PROBE")
    assert attached_bbox.po_bbox_prefilter is not None and "PROBE" not in attached_bbox.extra_clause
    assert _attach_custom_db_prefilter(base_q, no_bbox_scope, ctx_base, "a.npi", "PROBE") is base_q

    csv_q_min2 = _build_custom_csv_geo_branch(_make_geo_context(minimum=2, min_score=0), hooks)
    assert "1=0" in csv_q_min2.extra_clause and "confidence_score" not in csv_q_min2.extra_clause

    db_only_branches = await build_custom_geo_branches(
        SimpleNamespace(custom_scope=_make_scope(selected=(_make_pinned(location_count=0),))),
        ctx_base,
        hooks,
    )
    assert len(db_only_branches) == 1

    csv_only_branches = await build_custom_geo_branches(
        SimpleNamespace(custom_scope=_make_scope(selected=(_make_pinned(address_mode="csv_only", location_count=2),))),
        ctx_base,
        hooks,
    )
    assert len(csv_only_branches) == 1


@pytest.mark.asyncio
async def test_custom_member_npis_and_location_guards():
    """Cover fetch_custom_member_npis and fetch_custom_npi_locations_map guard branches."""
    csv_only_scope = _make_scope(selected=(_make_pinned(address_mode="csv_only", location_count=2),))
    unfiltered_scope = _make_scope(unfiltered=(_make_pinned(address_mode="db_plus_csv", location_count=2),))
    empty_loc_scope = _make_scope(selected=(_make_pinned(address_mode="db_plus_csv", location_count=0),))

    assert await fetch_custom_member_npis(_ScriptedDriver(), None, [1000000004]) == set()
    assert await fetch_custom_member_npis(_ScriptedDriver(), csv_only_scope, [1000000004], db_only=True) == set()

    member_driver = _ScriptedDriver(fetch_handler=lambda _s, _a: [{"npi": 1000000004}])
    assert await fetch_custom_member_npis(member_driver, unfiltered_scope, [1000000004], unfiltered=True) == {
        1000000004
    }

    empty_driver = _ScriptedDriver()
    assert await fetch_custom_npi_locations_map(empty_driver, None, [1000000004]) == {}
    assert (
        await fetch_custom_npi_locations_map(
            empty_driver, csv_only_scope, [1000000004], location_filter=CustomLocationFilter(min_address_sources=2)
        )
        == {}
    )
    assert await fetch_custom_npi_locations_map(empty_driver, empty_loc_scope, [1000000004]) == {}
    assert (
        await fetch_custom_npi_locations_map(
            empty_driver,
            csv_only_scope,
            [1000000004],
            location_filter=CustomLocationFilter(min_address_score=CUSTOM_NETWORK_ADDRESS_SCORE + 1),
        )
        == {}
    )


@pytest.mark.asyncio
async def test_custom_location_filters_and_formatting():
    """Cover filtered and default location fetches, formatting, and score floor merges."""
    csv_only_scope = _make_scope(selected=(_make_pinned(address_mode="csv_only", location_count=2),))
    unfiltered_scope = _make_scope(unfiltered=(_make_pinned(address_mode="db_plus_csv", location_count=2),))
    ak1 = "11111111-1111-1111-1111-111111111111"
    pk1 = "22222222-2222-2222-2222-222222222222"
    lk1 = "a" * 64
    loc_entry = {
        "npi": 1000000004,
        "address_key": ak1,
        "premise_key": None,
        "location_id": ak1,
        "location_key": lk1,
        "origin": "csv_geocoded",
        "first_line": "100 MAIN ST",
        "city_name": "AUSTIN",
        "state_code": "TX",
        "zip5": "78701",
        "zip4": "1234",
        "formatted_address": "100 MAIN ST, AUSTIN, TX 78701-1234",
        "lat": None,
        "long": None,
        "geo_source": "openaddresses",
        "address_score": 65,
    }
    loc_driver = _ScriptedDriver(fetch_handler=lambda _s, _a: [loc_entry])
    filtered_locs = await fetch_custom_npi_locations_map(
        loc_driver,
        unfiltered_scope,
        [1000000004],
        location_filter=CustomLocationFilter(
            address_key=ak1, address_site_key=pk1, location_keys=[lk1], min_address_score=45, unfiltered=True
        ),
    )
    assert filtered_locs[1000000004][0]["postal_code"] == "78701-1234"
    assert filtered_locs[1000000004][0]["address_site_key"] == ak1

    default_locs = await fetch_custom_npi_locations_map(loc_driver, csv_only_scope, [1000000004])
    assert default_locs[1000000004][0]["npi"] == 1000000004

    formatted = _format_custom_location_row({**loc_entry, "premise_key": pk1, "zip4": "", "lat": 30.26, "long": -97.74})
    assert formatted["postal_code"] == "78701" and formatted["lat"] == 30.26


@pytest.mark.asyncio
async def test_custom_score_floor_and_membership_merges():
    """Cover score floor edge cases and custom membership fetch/merge paths."""
    ak1 = "11111111-1111-1111-1111-111111111111"
    pk1 = "22222222-2222-2222-2222-222222222222"
    merged_locs = merge_custom_locations_with_score_floor(
        {1000000004: [{"address_key": ""}, {"address_key": ak1, "confidence_score": 80}, {"address_key": pk1}]},
        {1000000004: [{"address_key": ""}, {"address_key": ak1, "address_score": 65}, {"address_key": pk1}]},
        apply_score_floor=False,
    )
    assert merged_locs[1000000004][1]["confidence_score"] == 80
    assert "confidence_score" not in merged_locs[1000000004][2]

    floor_kept = merge_custom_locations_with_score_floor(
        {1000000004: [{"address_key": ak1, "confidence_score": 80}]},
        {1000000004: [{"address_key": ak1, "address_score": 65}]},
        apply_score_floor=True,
    )
    assert floor_kept[1000000004][0]["confidence_score"] == 80

    csv_only_scope = _make_scope(selected=(_make_pinned(address_mode="csv_only", location_count=2),))
    inactive_scope = _make_scope(selected=(_make_pinned(version=0, location_count=0),))
    assert await fetch_custom_npi_memberships_map(_ScriptedDriver(), None, {(1000000004, ak1): 1}) == {}
    assert await fetch_custom_npi_memberships_map(_ScriptedDriver(), inactive_scope, {(1000000004, ak1): 1}) == {}

    membership_driver = _ScriptedDriver(
        fetch_handler=lambda _s, _a: [
            {
                "npi": 1000000004,
                "address_key": "99999999-9999-9999-9999-999999999999",
                "network_id": 1500000001,
                "version": 2,
                "location_id": ak1,
                "origin": "csv_geocoded",
            }
        ]
    )
    assert await fetch_custom_npi_memberships_map(membership_driver, csv_only_scope, {(1000000004, ak1): 1}) == {}

    dup_entry = {"network_id": 1500000001, "provider_system": "npi", "provider_id": "1000000004", "location_id": ak1}
    merged_no_ev = merge_membership_maps({(1000000004, ak1): [dup_entry]}, {(1000000004, ak1): [dup_entry]})
    assert len(merged_no_ev[(1000000004, ak1)]) == 1
    merged_ev = merge_membership_maps(
        {(1000000004, ak1): [{**dup_entry, "evidence_ids": ["e1"]}]},
        {(1000000004, ak1): [{**dup_entry, "evidence_ids": ["e2", "e1"]}]},
    )
    assert merged_ev[(1000000004, ak1)][0]["evidence_ids"] == ["e1", "e2"]


# ---------------------------------------------------------------------------
# 3. custom_network_catalog_read: membership, catalog, FHIR, stats, providers
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_catalog_read_membership_and_catalog_filters():
    """Cover matched_custom_network_ids_for_npi and fetch_custom_catalog_items edge cases."""
    driver = _ScriptedDriver()
    assert await matched_custom_network_ids_for_npi(driver, "client-alpha", 1000000004, [10, 20]) == []
    assert await matched_custom_network_ids_for_npi(driver, None, 1000000004, [1500000001]) == []
    with pytest.raises(Forbidden):
        await matched_custom_network_ids_for_npi(driver, None, 1000000004, [1500000001], require_owned=True)

    unreadable = _ScriptedDriver(readable=False)
    assert await matched_custom_network_ids_for_npi(unreadable, "client-alpha", 1000000004, [1500000001]) == []
    with pytest.raises(ServiceUnavailable):
        await matched_custom_network_ids_for_npi(
            unreadable, "client-alpha", 1000000004, [1500000001], require_owned=True
        )

    owned_ok = _ScriptedDriver(fetch_handler=lambda _s, _a: [{"network_id": 1500000001}])
    assert await matched_custom_network_ids_for_npi(
        owned_ok, "client-alpha", 1000000004, [1500000001], require_owned=True, office_only=False
    ) == [1500000001]

    assert await fetch_custom_catalog_items(driver, None) == []
    assert await fetch_custom_catalog_items(unreadable, "client-alpha") == []
    assert await fetch_custom_catalog_items(driver, "client-alpha", network_ids=[10, 20]) == []

    cat_driver = _ScriptedDriver(
        fetch_handler=lambda _s, _a: [
            {
                "network_id": 1500000001,
                "display_name": "Alpha",
                "aliases": "{not-json",
                "active_version": None,
                "archived": True,
            },
            {
                "network_id": 1500000002,
                "display_name": "Beta",
                "aliases": ["Preferred", "Preferred", " "],
                "active_version": 3,
                "archived": True,
            },
        ]
    )
    entries = await fetch_custom_catalog_items(
        cat_driver,
        "client-alpha",
        network_ids=[1500000001, 1500000002],
        search_query=" Alpha ",
        archived=True,
    )
    assert entries[0]["aliases"] == [] and entries[0]["revision"] == 0
    assert entries[1]["aliases"] == ["Preferred"] and entries[1]["revision"] == 3
    assert "cn.archived" in cat_driver.recorded_sqls[-1] and "ILIKE" in cat_driver.recorded_sqls[-1]

    all_archived = await fetch_custom_catalog_items(cat_driver, "client-alpha", archived=None)
    assert len(all_archived) == 2 and "WHERE cn.owner_client_id = $1\n" in cat_driver.recorded_sqls[-1]


def test_catalog_timestamps_and_fhir_state_matching():
    """Cover _canonical_utc_iso and _is_fhir_state_match combinations."""
    aware = datetime(2026, 12, 30, 14, 0, tzinfo=timezone(timedelta(hours=2)))
    naive = datetime(2026, 12, 30, 12, 0)
    assert catalog_read._canonical_utc_iso(None) is None
    assert catalog_read._canonical_utc_iso(aware) == "2026-12-30T12:00:00Z"
    assert catalog_read._canonical_utc_iso(naive) == "2026-12-30T12:00:00Z"
    assert catalog_read._canonical_utc_iso("2026-12-30T12:00:00Z") == "2026-12-30T12:00:00Z"
    assert catalog_read._canonical_utc_iso("bad-ts") is None

    assert catalog_read._is_fhir_state_match(None, SimpleNamespace(state=())) is True
    assert catalog_read._is_fhir_state_match(None, SimpleNamespace(state=("CA",))) is False
    summary_ca = {"states": ["CA", "NV"], "core_states": ["CA"]}
    assert (
        catalog_read._is_fhir_state_match(
            summary_ca, SimpleNamespace(state=("CA", "NV"), state_scope="any", state_mode="all")
        )
        is True
    )
    assert (
        catalog_read._is_fhir_state_match(
            summary_ca, SimpleNamespace(state=("CA", "NV"), state_scope="core", state_mode="all")
        )
        is False
    )
    assert (
        catalog_read._is_fhir_state_match(
            summary_ca, SimpleNamespace(state=("TX",), state_scope="any", state_mode="any")
        )
        is False
    )


@pytest.mark.asyncio
async def test_catalog_stats_and_fhir_item_formatting():
    """Cover fetch_custom_network_stats_items and format_custom_fhir_catalog_items."""
    aware = datetime(2026, 12, 30, 14, 0, tzinfo=timezone(timedelta(hours=2)))
    stats_driver = _stats_scripted_driver(aware)

    assert await fetch_custom_network_stats_items(stats_driver, None, [1500000001]) == []
    assert await fetch_custom_network_stats_items(_ScriptedDriver(), "client-alpha", [1500000001]) == []
    assert await catalog_read._fetch_custom_state_stats_map(stats_driver, []) == {}

    stats_entries = await fetch_custom_network_stats_items(
        stats_driver,
        "client-alpha",
        [1500000001, 1500000002],
        include_states=True,
        include_specialties=True,
        include_state_specialties=True,
        state_codes=("ca",),
    )
    assert len(stats_entries) == 2
    assert stats_entries[0]["summary"]["office_npi_count"] == 7
    assert stats_entries[0]["summary"]["provider_only_npi_count"] == 3
    assert stats_entries[0]["summary"]["organization_npi_count"] == 4
    assert stats_entries[1]["summary"]["office_npi_count"] == 0
    assert stats_entries[1]["summary"]["provider_only_npi_count"] == 0
    assert "COUNT(DISTINCT l.npi)" in stats_driver.recorded_sqls[1]
    assert [sb["state_code"] for sb in stats_entries[0]["states_breakdown"]] == ["CA"]
    assert stats_entries[0]["specialties"] == [] and stats_entries[0]["state_specialties"] == []

    assert (
        await format_custom_fhir_catalog_items(
            stats_driver, "client-alpha", [], SimpleNamespace(), has_directory_manifest=True
        )
        == []
    )
    raw_entries = [
        {"network_id": 1500000001, "display_name": "Alpha", "aliases": [], "archived": False, "revision": 2},
        {"network_id": 1500000002, "display_name": "Empty", "aliases": [], "archived": False, "revision": 0},
    ]
    fhir_filtered = await format_custom_fhir_catalog_items(
        stats_driver,
        "client-alpha",
        raw_entries,
        SimpleNamespace(state=("CA",), state_scope="any", state_mode="any", include_stats=True),
        has_directory_manifest=False,
    )
    assert len(fhir_filtered) == 1
    assert fhir_filtered[0]["directory_available"] is False and "network_stats" in fhir_filtered[0]

    fhir_no_stats = await format_custom_fhir_catalog_items(
        stats_driver, "client-alpha", raw_entries[:1], SimpleNamespace(include_stats=False), has_directory_manifest=True
    )
    assert "network_stats" not in fhir_no_stats[0] and fhir_no_stats[0]["directory_available"] is True


@pytest.mark.asyncio
async def test_custom_providers_provider_level_and_guards():
    """Cover inactive scope, invalid provider ID, provider-level pagination, and empty branch guard."""
    inactive_scope = _make_scope(selected=(_make_pinned(version=0, location_count=0),))
    assert await read_custom_network_providers(_ScriptedDriver(), inactive_scope) == (0, [])

    mixed_scope = _make_scope(
        selected=(
            _make_pinned(network_id=1500000001, version=2, address_mode="db_plus_csv", location_count=5),
            _make_pinned(network_id=1500000002, version=1, address_mode="csv_only", location_count=3),
        ),
        custom_schema="serving_gen1",
        custom_table="shadow_tbl",
    )
    assert await read_custom_network_providers(
        _ScriptedDriver(), mixed_scope, CustomProvidersQuery(provider_id="bad-npi")
    ) == (0, [])

    prov_driver = _ScriptedDriver(
        fetchval_handler=lambda _s, _a: 1,
        fetch_handler=lambda _s, _a: [
            {
                "npi": 1000000004,
                "matched_ids": [1500000001],
                "matched_versions": [2],
                "display_name": "Jane Doe",
            }
        ],
    )
    total_p, prov_list = await read_custom_network_providers(
        prov_driver,
        mixed_scope,
        CustomProvidersQuery(provider_id="1000000004", membership_level="provider", limit=10, offset=0),
    )
    assert total_p == 1 and prov_list[0]["network_memberships"][0]["evidence_ids"] == [
        "custom_network:1500000001:v2:1000000004"
    ]

    csv_only_scope = _make_scope(selected=(_make_pinned(address_mode="csv_only", location_count=3),))
    assert await read_custom_network_providers(
        _ScriptedDriver(), csv_only_scope, CustomProvidersQuery(min_address_sources=2)
    ) == (0, [])


@pytest.mark.asyncio
async def test_custom_providers_office_level_and_formatting():
    """Cover DB+CSV office SQL generation, shadow guard, JSON string parsing, and empty pages."""
    mixed_scope = _make_scope(
        selected=(
            _make_pinned(network_id=1500000001, version=2, address_mode="db_plus_csv", location_count=5),
            _make_pinned(network_id=1500000002, version=1, address_mode="csv_only", location_count=3),
        ),
        custom_schema="serving_gen1",
        custom_table="shadow_tbl",
    )
    ak1 = "11111111-1111-1111-1111-111111111111"
    office_driver = _ScriptedDriver(
        fetch_handler=lambda _s, _a: [
            {
                "total_count": 2,
                "npi": 1000000004,
                "display_name": "Jane Doe",
                "locations_json": '[{"location_id":"' + ak1 + '","location_key":"' + "a" * 64 + '"}]',
            }
        ]
    )
    office_total, office_providers = await read_custom_network_providers(
        office_driver,
        mixed_scope,
        CustomProvidersQuery(location_id=ak1, min_address_sources=2, lat=30.2, long=-97.7, radius_miles=10.0),
    )
    assert office_total == 2 and len(office_providers) == 1
    assert "shadow_tbl" in office_driver.recorded_sqls[-1] and "source_count" in office_driver.recorded_sqls[-1]

    no_min_total, _ = await read_custom_network_providers(
        office_driver, mixed_scope, CustomProvidersQuery(min_address_sources=0)
    )
    assert no_min_total == 2 and "source_count" not in office_driver.recorded_sqls[-1]

    assert catalog_read._format_custom_office_providers([]) == (0, [])
    assert catalog_read._format_custom_office_providers([{"total_count": 5, "npi": None, "locations_json": []}]) == (
        5,
        [],
    )


# ---------------------------------------------------------------------------
# 4. Endpoint & caller integration helpers (catalog, providers, metadata, geo)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_catalog_endpoint_stats_and_membership(monkeypatch):
    """Exercise custom stats and provider membership helpers in api/endpoint/network_catalog.py."""
    manifest = SimpleNamespace(generation_id=12, approved_custom_revision=3)
    stats_selector = _StatsSelector(network_ids=(10, 1500000001))
    monkeypatch.setattr(
        "process.network_stats_read.read_network_stats",
        AsyncMock(return_value=[{"network_id": 10, "summary": {"total_npi_count": 5}}]),
    )
    monkeypatch.setattr(
        read_scope,
        "fetch_custom_network_stats_items",
        AsyncMock(return_value=[{"network_id": 1500000001, "summary": {"total_npi_count": 2}}]),
    )
    stats_page = await catalog_endpoint._read_network_stats_page(
        _ScriptedDriver(), stats_selector, frozenset(), "client-alpha", manifest
    )
    assert [entry["network_id"] for entry in stats_page["items"]] == [10, 1500000001]

    with pytest.raises(RegistryNetworkCatalogError):
        await catalog_endpoint._read_network_stats_page(
            _ScriptedDriver(), stats_selector, frozenset({1500000001}), "client-alpha", manifest
        )

    mem_selector = _MembershipSelector(npi="1000000004", network_ids=(10, 1500000001), office_only=True)
    monkeypatch.setattr(
        catalog_endpoint,
        "read_provider_network_membership",
        AsyncMock(return_value={"matched_network_ids": [10]}),
    )
    monkeypatch.setattr(read_scope, "matched_custom_network_ids_for_npi", AsyncMock(return_value=[1500000001]))
    mem_page = await catalog_endpoint._read_provider_membership_page(
        _ScriptedDriver(), mem_selector, frozenset(), "client-alpha", manifest
    )
    assert mem_page["matched_network_ids"] == [10, 1500000001]

    with pytest.raises(RegistryNetworkCatalogError):
        await catalog_endpoint._read_provider_membership_page(
            _ScriptedDriver(), mem_selector, frozenset({1500000001}), "client-alpha", manifest
        )


@pytest.mark.asyncio
async def test_catalog_endpoint_list_detail_and_fhir(monkeypatch):
    """Exercise custom catalog list, detail, and FHIR page merging in network_catalog.py."""
    manifest = SimpleNamespace(generation_id=12, approved_custom_revision=3)
    monkeypatch.setattr(
        catalog_endpoint,
        "read_registry_network_catalog",
        AsyncMock(return_value={"total": 1, "offset": 0, "limit": 25, "items": [{"network_id": 10}]}),
    )
    monkeypatch.setattr(
        read_scope,
        "fetch_custom_catalog_items",
        AsyncMock(return_value=[{"network_id": 1500000001, "display_name": "Alpha"}]),
    )
    list_sel = SimpleNamespace(source="custom", benefit_code=None, search=None, archived=False, limit=10, offset=0)
    custom_only_page = await catalog_endpoint._read_catalog_list_page(
        _ScriptedDriver(), list_sel, frozenset(), {}, "client-alpha", manifest
    )
    assert custom_only_page["total"] == 1 and custom_only_page["items"][0]["network_id"] == 1500000001

    mixed_sel = SimpleNamespace(source=None, benefit_code=None, search=None, archived=False, limit=10, offset=0)
    mixed_page = await catalog_endpoint._read_catalog_list_page(
        _ScriptedDriver(), mixed_sel, frozenset(), {}, "client-alpha", manifest
    )
    assert mixed_page["total"] == 2 and len(mixed_page["items"]) == 2

    detail_page = await catalog_endpoint._read_custom_catalog_detail(
        _ScriptedDriver(), 1500000001, frozenset(), "client-alpha", manifest
    )
    assert detail_page["total"] == 1 and detail_page["items"][0]["network_id"] == 1500000001

    with pytest.raises(RegistryNetworkCatalogError):
        await catalog_endpoint._read_custom_catalog_detail(
            _ScriptedDriver(), 1500000001, frozenset({1500000001}), "client-alpha", manifest
        )

    fhir_merged = catalog_endpoint._merge_custom_catalog_items(
        {"total": 1, "items": [{"network_id": 10}]},
        [{"network_id": 1500000001}],
        offset=0,
        limit=1,
        is_fhir_plans=True,
    )
    assert fhir_merged["next_offset"] == 1 and "has_more" not in fhir_merged


def test_providers_endpoint_entry_merges():
    """Exercise office-level and provider-level custom provider merge helpers."""
    shared_lkey = "b" * 64
    merged_office = providers_endpoint._merge_provider_entries(
        [
            {
                "provider_system": "npi",
                "provider_id": "1000000004",
                "display_name": None,
                "npi": 1000000004,
                "locations": [{"location_id": "2", "location_key": shared_lkey}],
            }
        ],
        [
            {
                "provider_system": "npi",
                "provider_id": "1000000004",
                "display_name": "Jane Doe",
                "npi": 1000000004,
                "locations": [
                    {"location_id": "1", "location_key": shared_lkey},
                    {"location_id": "3", "location_key": "c" * 64},
                ],
            }
        ],
    )
    assert merged_office[0]["display_name"] == "Jane Doe"
    assert len(merged_office[0]["locations"]) == 2

    merged_prov = providers_endpoint._merge_provider_entries(
        [
            {
                "provider_system": "npi",
                "provider_id": "1000000004",
                "display_name": "Jane Doe",
                "npi": 1000000004,
                "network_memberships": [{"network_id": 10, "evidence_ids": ["s1"]}],
            }
        ],
        [
            {
                "provider_system": "npi",
                "provider_id": "1000000004",
                "display_name": "Jane Doe",
                "npi": 1000000004,
                "network_memberships": [
                    {"network_id": 10, "evidence_ids": ["s2"]},
                    {"network_id": 1500000001, "evidence_ids": ["c1"]},
                ],
            }
        ],
        provider_level=True,
    )
    assert [entry["network_id"] for entry in merged_prov[0]["network_memberships"]] == [10, 1500000001]


@pytest.mark.asyncio
async def test_providers_endpoint_custom_detail(monkeypatch):
    """Exercise custom provider detail composition and not-found handling."""
    manifest = SimpleNamespace(generation_id=12)
    custom_scope = _make_scope(selected=(_make_pinned(),))
    params_by_name = {
        "office_filters": {},
        "membership_level": "all",
        "limit": 10,
        "offset": 0,
        "access_scope_sha256": None,
    }
    monkeypatch.setattr(providers_endpoint, "_read_optional_standard_detail", AsyncMock(return_value=None))
    custom_prov_entry = {
        "provider_system": "npi",
        "provider_id": "1000000004",
        "display_name": "Jane Doe",
        "npi": 1000000004,
        "network_memberships": [],
    }
    monkeypatch.setattr(
        read_scope,
        "read_custom_network_providers",
        AsyncMock(side_effect=[(1, [custom_prov_entry]), (0, [])]),
    )
    monkeypatch.setattr(read_scope, "matched_custom_network_ids_for_npi", AsyncMock(return_value=[1500000001]))
    detail_doc = await providers_endpoint._read_custom_provider_detail(
        _ScriptedDriver(),
        manifest,
        params_by_name,
        ((), (1500000001,), "client-alpha", custom_scope),
        ("npi", "1000000004"),
    )
    assert detail_doc["membership_level"] == "provider" and detail_doc["matched_network_ids"] == [1500000001]

    monkeypatch.setattr(read_scope, "read_custom_network_providers", AsyncMock(return_value=(0, [])))
    with pytest.raises(NetworkProviderNotFound):
        await providers_endpoint._read_custom_provider_detail(
            _ScriptedDriver(),
            manifest,
            {**params_by_name, "membership_level": "office"},
            ((), (1500000001,), "client-alpha", custom_scope),
            ("npi", "1000000004"),
        )


@pytest.mark.asyncio
async def test_providers_endpoint_mixed_page(monkeypatch):
    """Exercise mixed standard+custom provider page window guard and merging."""
    manifest = SimpleNamespace(generation_id=12)
    custom_scope = _make_scope(selected=(_make_pinned(),))
    params_by_name = {
        "office_filters": {},
        "membership_level": "office",
        "limit": 10,
        "offset": 0,
        "access_scope_sha256": None,
    }
    with pytest.raises(NetworkProviderReadError):
        await providers_endpoint._read_custom_provider_page(
            _ScriptedDriver(),
            manifest,
            {**params_by_name, "offset": 990, "limit": 20},
            (10,),
            custom_scope,
        )

    monkeypatch.setattr(
        providers_endpoint,
        "_fetch_standard_provider_window",
        AsyncMock(return_value=(1, [{"provider_system": "npi", "provider_id": "1000000004", "locations": []}])),
    )
    monkeypatch.setattr(
        read_scope,
        "read_custom_network_providers",
        AsyncMock(return_value=(1, [{"provider_system": "npi", "provider_id": "1000000005", "locations": []}])),
    )
    mixed_page = await providers_endpoint._read_custom_provider_page(
        _ScriptedDriver(), manifest, params_by_name, (10,), custom_scope
    )
    assert mixed_page["total_count"] == 2 and len(mixed_page["providers"]) == 2


@pytest.mark.asyncio
async def test_metadata_projection_and_po_custom_merges(monkeypatch):
    """Exercise custom metadata projection and PO fallback flag clearing on custom DB rows."""
    custom_only_scope = SimpleNamespace(is_custom_only=True, has_custom_networks=True, custom_scope=_make_scope())
    assert await _read_standard_projected_memberships(
        None, None, {}, custom_only_scope, include_evidence=False, allowed_location_keys_by_office=None
    ) == ({}, None)

    ak1 = "11111111-1111-1111-1111-111111111111"
    lk1 = "d" * 64
    custom_fact = {
        "network_id": 1500000001,
        "provider_system": "npi",
        "provider_id": "1000000004",
        "location_id": ak1,
    }
    monkeypatch.setattr(
        read_scope,
        "fetch_custom_npi_memberships_map",
        AsyncMock(return_value={(1000000004, ak1): [custom_fact]}),
    )
    matched_locs: set[tuple[int, str, str]] = set()
    merged_meta = await _merge_custom_projected_memberships(
        _ScriptedDriver(),
        custom_only_scope,
        {(1000000004, ak1): 1},
        {},
        include_evidence=False,
        location_match_state=({(1000000004, ak1): (lk1,)}, matched_locs),
    )
    assert (1000000004, ak1) in merged_meta and (1000000004, ak1, lk1) in matched_locs

    cleared = _merge_custom_db_rows(
        [{"location_key": lk1, PO_FALLBACK_ROW_FLAG: True}],
        [{"location_key": lk1}],
    )
    assert PO_FALLBACK_ROW_FLAG not in cleared[0]


@pytest.mark.asyncio
async def test_po_csv_filter_and_geo_skip_primary_cte(monkeypatch):
    """Exercise PO custom augmentation filters and geo CTE with skip_primary_branch."""
    ak1 = "11111111-1111-1111-1111-111111111111"
    lk1 = "d" * 64
    lk2 = "e" * 64
    unselected_scope = _make_scope(unfiltered=(_make_pinned(),))
    base_input = {1000000004: [{"address_key": ak1, "location_key": lk1}]}
    empty_query: Any = SimpleNamespace(address_model=object(), unique_npis=(1000000004,))
    empty_hooks: Any = SimpleNamespace()
    assert (
        await _augment_custom_db_addresses(
            base_input,
            empty_query,
            empty_hooks,
            unselected_scope,
            cn_session=_ScriptedDriver(),
            map_rows=lambda _r: {},
        )
        is base_input
    )

    csv_loc = {
        "address_key": "33333333-3333-3333-3333-333333333333",
        "location_key": lk2,
        "_custom_network_location": True,
    }
    monkeypatch.setattr(read_scope, "fetch_custom_npi_locations_map", AsyncMock(return_value={1000000004: [csv_loc]}))
    filtered_csv = await _augment_custom_csv_addresses(
        base_input,
        (1000000004,),
        _make_scope(selected=(_make_pinned(),)),
        {"address_row_identities": [f"location:{lk1}"]},
        cn_session=_ScriptedDriver(),
    )
    assert [row_entry["location_key"] for row_entry in filtered_csv[1000000004]] == [lk1]

    branch = _make_nearby_query(address_table_sql="custom_csv_rel", address_has_geog=True)
    skip_primary_query = _make_nearby_query(
        address_table_sql="std_rel", extra_geo_branches=(branch,), skip_primary_branch=True
    )
    cte_sql = _combined_eligible_geo_cte(skip_primary_query)
    assert "custom_csv_rel" in cte_sql and "std_rel" not in cte_sql


@pytest.mark.asyncio
async def test_catalog_endpoint_fhir_detail_and_error_paths(monkeypatch):
    """Exercise FHIR custom detail, FHIR list merge, stats errors, and membership errors."""
    from process.network_stats_read import NetworkStatsDenied, NetworkStatsRequestInvalid, NetworkStatsUnavailable

    manifest = SimpleNamespace(generation_id=12, approved_custom_revision=3)
    stats_selector = _StatsSelector(network_ids=(10, 1500000001))
    for exc_cls in (NetworkStatsDenied, NetworkStatsUnavailable, NetworkStatsRequestInvalid):
        monkeypatch.setattr("process.network_stats_read.read_network_stats", AsyncMock(side_effect=exc_cls("err")))
        with pytest.raises(RegistryNetworkCatalogError):
            await catalog_endpoint._read_network_stats_page(
                _ScriptedDriver(), stats_selector, frozenset(), "client-alpha", manifest
            )

    monkeypatch.setattr("process.network_stats_read.read_network_stats", AsyncMock(return_value={"items": []}))
    monkeypatch.setattr(read_scope, "fetch_custom_network_stats_items", AsyncMock(return_value=[]))
    with pytest.raises(RegistryNetworkCatalogError):
        await catalog_endpoint._read_network_stats_page(
            _ScriptedDriver(), stats_selector, frozenset(), "client-alpha", manifest
        )

    mem_selector = _MembershipSelector(npi="1000000004", network_ids=(1500000001,))
    monkeypatch.setattr(read_scope, "matched_custom_network_ids_for_npi", AsyncMock(side_effect=NotFound("missing")))
    with pytest.raises(RegistryNetworkCatalogError):
        await catalog_endpoint._read_provider_membership_page(
            _ScriptedDriver(), mem_selector, frozenset(), "client-alpha", manifest
        )

    fhir_query = SimpleNamespace(archived=False, search=None, offset=0, limit=10, state=(), benefit_code=None)
    fhir_sel = SimpleNamespace(network_id=1500000001, query=fhir_query)
    monkeypatch.setattr("process.registry_fhir_catalog_read._prepare_read_query", lambda q, _nid: q)
    monkeypatch.setattr(
        "process.registry_fhir_catalog_read._metadata_pin",
        AsyncMock(return_value={"metadata_generation": "7", "metadata_approved_revision": 2}),
    )
    monkeypatch.setattr("process.registry_fhir_catalog_read._directory_manifest", AsyncMock(return_value=manifest))
    monkeypatch.setattr("process.registry_fhir_catalog_read._require_state_search_manifest", lambda _q, _m: None)
    monkeypatch.setattr("process.registry_fhir_catalog_read._continuation_scope", lambda *_a: "sha-token")
    monkeypatch.setattr(
        read_scope,
        "fetch_custom_catalog_items",
        AsyncMock(
            return_value=[
                {"network_id": 1500000001, "display_name": "Alpha", "aliases": [], "archived": False, "revision": 1}
            ]
        ),
    )
    fhir_detail = await catalog_endpoint._read_fhir_catalog_page(
        _ScriptedDriver(), fhir_sel, frozenset(), {}, "client-alpha", manifest
    )
    assert fhir_detail["total"] == 1 and fhir_detail["continuation_scope_sha256"] == "sha-token"

    monkeypatch.setattr(
        catalog_endpoint,
        "read_fhir_catalog",
        AsyncMock(return_value={"generation": "12", "total": 1, "items": [{"network_id": 10}]}),
    )
    fhir_list = await catalog_endpoint._read_fhir_catalog_page(
        _ScriptedDriver(), SimpleNamespace(network_id=None, query=fhir_query), frozenset(), {}, "client-alpha", manifest
    )
    assert fhir_list["total"] == 2 and len(fhir_list["items"]) == 2


@pytest.mark.asyncio
async def test_providers_endpoint_dispatch_and_custom_only_page(monkeypatch):
    """Exercise custom-only page, _read_optional_standard_detail, and _dispatch_provider_document."""
    manifest = SimpleNamespace(generation_id=12)
    custom_scope = _make_scope(selected=(_make_pinned(),))
    params_by_name = {
        "network_ids": (1500000001,),
        "office_filters": {},
        "membership_level": "provider",
        "limit": 10,
        "offset": 0,
        "access_scope_sha256": None,
    }
    assert (
        await providers_endpoint._read_optional_standard_detail(
            _ScriptedDriver(), manifest, params_by_name, (), ("npi", "1000000004")
        )
        is None
    )
    monkeypatch.setattr(
        providers_endpoint,
        "_read_standard_provider_document",
        AsyncMock(side_effect=NetworkProviderNotFound("absent")),
    )
    assert (
        await providers_endpoint._read_optional_standard_detail(
            _ScriptedDriver(), manifest, params_by_name, (10,), ("npi", "1000000004")
        )
        is None
    )

    office_entry = {
        "provider_system": "npi",
        "provider_id": "1000000004",
        "display_name": "Jane Doe",
        "npi": 1000000004,
        "locations": [{"location_id": "1", "location_key": "a" * 64}],
    }
    monkeypatch.setattr(
        read_scope,
        "read_custom_network_providers",
        AsyncMock(side_effect=[(1, [office_entry]), (1, [office_entry])]),
    )
    entries = await providers_endpoint._read_custom_detail_entries(
        _ScriptedDriver(), custom_scope, {}, "1000000004", "all"
    )
    assert entries == [office_entry]

    monkeypatch.setattr(read_scope, "resolve_custom_network_read_scope", AsyncMock(return_value=custom_scope))
    monkeypatch.setattr(read_scope, "read_custom_network_providers", AsyncMock(return_value=(1, [office_entry])))
    custom_only_page = await providers_endpoint._dispatch_provider_document(
        _ScriptedDriver(), manifest, params_by_name, ("client-alpha", None, None), (None, None)
    )
    assert custom_only_page["total_count"] == 1 and custom_only_page["membership_level"] == "provider"


@pytest.mark.asyncio
async def test_po_npi_custom_db_stmt_and_augmentation(monkeypatch):
    """Exercise _execute_custom_public_base_stmt and _augment_custom_db_addresses."""
    from sqlalchemy import select

    from api.network_provider_only_npi import _execute_custom_public_base_stmt
    from db.models import EntityAddressUnified

    custom_scope = _make_scope(selected=(_make_pinned(),))
    sa_session = _AsyncSessionStub(lambda _sql, _params: _StubSessionResult(mapped_rows=[]))
    stmt = select(EntityAddressUnified.npi, EntityAddressUnified.address_key)
    await _execute_custom_public_base_stmt(
        stmt, custom_scope, session=sa_session, cap_deadline=AsyncMock(), read_fn=lambda fn: fn()
    )
    assert "serving_gen1" in sa_session.recorded_queries[0][0]

    lk1 = "f" * 64
    monkeypatch.setattr(read_scope, "fetch_custom_member_npis", AsyncMock(return_value={1000000004}))
    monkeypatch.setattr("api.network_provider_only_npi._build_batch_statement", lambda _q, _n, _f: stmt)
    db_query: Any = SimpleNamespace(address_model=EntityAddressUnified, unique_npis=(1000000004,))
    db_hooks: Any = SimpleNamespace(npi_batch_address_filters=(), cap_deadline=AsyncMock(), read_fn=lambda fn: fn())
    augmented = await _augment_custom_db_addresses(
        {1000000004: [{"location_key": lk1, PO_FALLBACK_ROW_FLAG: True}]},
        db_query,
        db_hooks,
        custom_scope,
        cn_session=sa_session,
        map_rows=lambda _r: {1000000004: [{"location_key": lk1}]},
    )
    assert PO_FALLBACK_ROW_FLAG not in augmented[1000000004][0]

    monkeypatch.setattr(read_scope, "fetch_custom_npi_locations_map", AsyncMock(return_value={}))
    assert (
        await _augment_custom_csv_addresses(augmented, (1000000004,), custom_scope, None, cn_session=sa_session)
        is augmented
    )


@pytest.mark.asyncio
async def test_unfiltered_custom_metadata_projection(monkeypatch):
    """Exercise unfiltered custom-network metadata projection onto provider address lists."""
    from api.provider_detail_network_metadata import project_provider_network_metadata

    ak1 = "11111111-1111-1111-1111-111111111111"
    unf_scope = _make_scope(unfiltered=(_make_pinned(),))
    token = set_unfiltered_custom_scope(unf_scope)
    try:
        custom_fact = {
            "network_id": 1500000001,
            "provider_system": "npi",
            "provider_id": "1000000004",
            "location_id": ak1,
        }
        monkeypatch.setattr(
            read_scope,
            "fetch_custom_npi_memberships_map",
            AsyncMock(return_value={(1000000004, ak1): [custom_fact]}),
        )
        provider_entries = [{"npi": 1000000004, "address_list": [{"address_key": ak1}]}]
        projected = await project_provider_network_metadata(provider_entries, session=_ScriptedDriver())
        assert projected[0]["address_list"][0]["network_memberships"][0]["network_id"] == 1500000001
    finally:
        reset_unfiltered_custom_scope(token)


@pytest.mark.asyncio
async def test_stats_clamping_fallback_and_public_base_office_keys():
    """Cover stats office_npi_count clamping/fallback and public-base office key checks."""
    opts = catalog_read._CustomStatsFormatOptions(
        include_states=False, include_specialties=False, include_state_specialties=False, allowed_states=None
    )
    clamped = catalog_read._format_custom_stats_entry(
        {
            "network_id": 1500000001,
            "member_count": 5,
            "location_count": 10,
            "type1_count": 3,
            "type2_count": 2,
            "office_npi_count": 9,
            "updated_at": None,
        },
        (),
        opts,
    )
    assert clamped["summary"]["office_npi_count"] == 5 and clamped["summary"]["provider_only_npi_count"] == 0

    legacy = catalog_read._format_custom_stats_entry(
        {
            "network_id": 1500000002,
            "member_count": 10,
            "location_count": 4,
            "type1_count": 6,
            "type2_count": 4,
            "updated_at": None,
        },
        (),
        opts,
    )
    assert legacy["summary"]["office_npi_count"] == 4 and legacy["summary"]["provider_only_npi_count"] == 6

    shadow_scope = _make_scope(
        selected=(_make_pinned(),),
        custom_schema="serving_gen1",
        custom_table="addr_shadow",
        has_inferred_npi=False,
    )
    assert await catalog_read.fetch_public_base_office_keys(_ScriptedDriver(), shadow_scope, []) == set()
    ak1 = "11111111-1111-4111-8111-111111111111"
    base_driver = _ScriptedDriver(fetch_handler=lambda _s, _a: [{"npi": 1000000004, "address_key": ak1}])
    found = await catalog_read.fetch_public_base_office_keys(base_driver, shadow_scope, [(1000000004, ak1)])
    assert found == {(1000000004, ak1)}
    assert "addr_shadow" in base_driver.recorded_sqls[-1] and "a.npi = sel.npi" in base_driver.recorded_sqls[-1]


@pytest.mark.asyncio
async def test_catalog_membership_propagates_503_and_db_errors(monkeypatch):
    """Ensure only ownership/validation denials become 404 while 503 and DB errors propagate."""
    manifest = SimpleNamespace(generation_id=12, approved_custom_revision=3)
    mem_selector = _MembershipSelector(npi="1000000004", network_ids=(1500000001,), office_only=True)

    for denial_exc in (Forbidden("no client"), NotFound("missing"), InvalidUsage("bad")):
        monkeypatch.setattr(read_scope, "matched_custom_network_ids_for_npi", AsyncMock(side_effect=denial_exc))
        with pytest.raises(RegistryNetworkCatalogError, match="registry_network_catalog_detail_denied"):
            await catalog_endpoint._read_provider_membership_page(
                _ScriptedDriver(), mem_selector, frozenset(), "client-alpha", manifest
            )

    monkeypatch.setattr(
        read_scope, "matched_custom_network_ids_for_npi", AsyncMock(side_effect=ServiceUnavailable("unavailable"))
    )
    with pytest.raises(ServiceUnavailable):
        await catalog_endpoint._read_provider_membership_page(
            _ScriptedDriver(), mem_selector, frozenset(), "client-alpha", manifest
        )

    monkeypatch.setattr(read_scope, "matched_custom_network_ids_for_npi", AsyncMock(side_effect=RuntimeError("db")))
    with pytest.raises(RuntimeError, match="db"):
        await catalog_endpoint._read_provider_membership_page(
            _ScriptedDriver(), mem_selector, frozenset(), "client-alpha", manifest
        )


def _office_entry(npi_num: int, loc_key: str) -> dict[str, Any]:
    return {
        "provider_system": "npi",
        "provider_id": f"{npi_num:010d}",
        "display_name": f"Doc {npi_num}",
        "npi": npi_num,
        "locations": [{"location_id": f"00000000-0000-4000-8000-{npi_num:012d}", "location_key": loc_key}],
    }


@pytest.mark.asyncio
async def test_mixed_provider_page_refills_after_dedupe_and_lookahead(monkeypatch):
    """Ensure mixed provider paging refills underfilled windows and enforces boundary lookahead."""
    manifest = SimpleNamespace(generation_id=12)
    custom_scope = _make_scope(selected=(_make_pinned(),))
    base_params = {
        "office_filters": {},
        "membership_level": "office",
        "limit": 2,
        "offset": 0,
        "access_scope_sha256": None,
    }
    dup_key = "a" * 64
    std_entries = [_office_entry(1000000001, dup_key), _office_entry(1000000005, "e" * 64)]
    custom_entries = [
        _office_entry(1000000002, dup_key),
        _office_entry(1000000003, dup_key),
        _office_entry(1000000004, "d" * 64),
    ]

    async def _fake_std(_drv, _man, _p, _sids, wlim, *, start_offset=0):
        return len(std_entries), std_entries[start_offset:wlim]

    async def _fake_custom(_drv, _cs, query):
        return len(custom_entries), custom_entries[query.offset : query.offset + query.limit]

    monkeypatch.setattr(providers_endpoint, "_fetch_standard_provider_window", _fake_std)
    monkeypatch.setattr(read_scope, "read_custom_network_providers", _fake_custom)
    page = await providers_endpoint._read_custom_provider_page(
        _ScriptedDriver(), manifest, base_params, (10,), custom_scope
    )
    assert [entry["provider_id"] for entry in page["providers"]] == ["1000000001", "1000000004"]
    assert page["total_count"] == 3 and page["has_more"] is True

    std_overlap_entries = [
        _office_entry(1000000001, dup_key),
        _office_entry(1000000002, dup_key),
        _office_entry(1000000003, "c" * 64),
    ]
    custom_overlap_entries = [
        _office_entry(1000000001, dup_key),
        _office_entry(1000000002, dup_key),
        _office_entry(1000000004, "d" * 64),
    ]

    async def _fake_std_ov(_drv, _man, _p, _sids, wlim, *, start_offset=0):
        return len(std_overlap_entries), std_overlap_entries[start_offset:wlim]

    async def _fake_custom_ov(_drv, _cs, query):
        return len(custom_overlap_entries), custom_overlap_entries[query.offset : query.offset + query.limit]

    monkeypatch.setattr(providers_endpoint, "_fetch_standard_provider_window", _fake_std_ov)
    monkeypatch.setattr(read_scope, "read_custom_network_providers", _fake_custom_ov)
    refilled = await providers_endpoint._read_custom_provider_page(
        _ScriptedDriver(), manifest, base_params, (10,), custom_scope
    )
    assert [entry["provider_id"] for entry in refilled["providers"]] == ["1000000001", "1000000003"]
    assert refilled["total_count"] == 3 and refilled["has_more"] is True


@pytest.mark.asyncio
async def test_mixed_provider_page_uses_exact_union_total_and_helpers(monkeypatch):
    """Cover exact union total SQL across offsets, zero-side shortcuts, and helper edge cases."""
    from api.network_provider_read import NetworkProviderReadUnavailable

    manifest = SimpleNamespace(generation_id=12)
    custom_scope = _make_scope(selected=(_make_pinned(),))
    std_items = [_office_entry(1000000001 + idx, f"{idx:064x}") for idx in range(10)]
    custom_items = [_office_entry(1000000006 + idx, f"{100 + idx:064x}") for idx in range(10)]

    async def _fake_std(_drv, _man, _p, _sids, wlim, *, start_offset=0):
        return len(std_items), std_items[start_offset:wlim]

    async def _fake_custom(_drv, _cs, query):
        return len(custom_items), custom_items[query.offset : query.offset + query.limit]

    union_mock = AsyncMock(return_value=15)
    monkeypatch.setattr(providers_endpoint, "_fetch_standard_provider_window", _fake_std)
    monkeypatch.setattr(read_scope, "read_custom_network_providers", _fake_custom)
    monkeypatch.setattr(providers_endpoint, "_count_mixed_provider_union", union_mock)

    base_params = {
        "office_filters": {},
        "membership_level": "office",
        "limit": 2,
        "offset": 0,
        "access_scope_sha256": None,
    }
    page_zero = await providers_endpoint._read_custom_provider_page(
        _ScriptedDriver(), manifest, base_params, (10,), custom_scope
    )
    page_two = await providers_endpoint._read_custom_provider_page(
        _ScriptedDriver(), manifest, {**base_params, "offset": 2}, (10,), custom_scope
    )
    assert page_zero["total_count"] == 15 and page_two["total_count"] == 15
    assert page_zero["has_more"] is True and union_mock.await_count == 2

    monkeypatch.setattr(providers_endpoint, "_fetch_standard_provider_window", AsyncMock(return_value=(0, [])))
    zero_std = await providers_endpoint._read_custom_provider_page(
        _ScriptedDriver(), manifest, base_params, (10,), custom_scope
    )
    assert zero_std["total_count"] == 10

    monkeypatch.setattr(providers_endpoint, "_fetch_standard_provider_window", _fake_std)
    monkeypatch.setattr(read_scope, "read_custom_network_providers", AsyncMock(return_value=(0, [])))
    zero_custom = await providers_endpoint._read_custom_provider_page(
        _ScriptedDriver(), manifest, base_params, (10,), custom_scope
    )
    assert zero_custom["total_count"] == 10

    assert providers_endpoint._needs_more_mixed_entries([std_items[0]], [], 1, False, 0) is False
    with pytest.raises(NetworkProviderReadUnavailable):
        providers_endpoint._extract_identities_cte_prefix("SELECT 1")


@pytest.mark.asyncio
async def test_count_mixed_provider_union_compiles_office_and_provider_sql(monkeypatch):
    """Verify exact union count SQL builds contiguous asyncpg parameters for both levels."""
    from contextlib import nullcontext

    from api import network_provider_only_read as po_read
    from api import network_provider_read as std_read

    manifest = SimpleNamespace(generation_id=12)
    db_csv_scope = _make_scope(
        selected=(
            _make_pinned(network_id=1500000001, version=2, address_mode="db_plus_csv", location_count=2),
            _make_pinned(network_id=1500000002, version=1, address_mode="csv_only", location_count=2),
        )
    )
    inactive_scope = _make_scope(selected=(_make_pinned(version=0, location_count=0),))
    csv_only_scope = _make_scope(selected=(_make_pinned(address_mode="csv_only", location_count=2),))
    assert catalog_read.build_custom_identities_cte(inactive_scope, CustomProvidersQuery()) is None
    assert catalog_read.build_custom_identities_cte(csv_only_scope, CustomProvidersQuery(min_address_sources=2)) is None

    monkeypatch.setattr(providers_endpoint, "_provider_catalog_scope", AsyncMock(return_value=("rec", "net")))
    monkeypatch.setattr(providers_endpoint.catalog, "effective_catalog_read_scope", lambda *_a: nullcontext())
    office_sql_stub = (
        "WITH identities AS MATERIALIZED (SELECT DISTINCT provider_system, provider_id FROM tbl "
        "WHERE network_id=ANY($1::text::integer[]) AND ($9::uuid IS NULL)), "
        "page_identities AS MATERIALIZED (SELECT * FROM identities)"
    )
    monkeypatch.setattr(std_read, "_provider_query", lambda *_a, **_kw: (office_sql_stub, ()))
    captured: dict[str, Any] = {}
    driver = _ScriptedDriver(fetchval_handler=lambda s, a: captured.update(sql=s, args=a) or 42)
    office_params = {"office_filters": {}, "membership_level": "office", "access_scope_sha256": None}
    assert (
        await providers_endpoint._count_mixed_provider_union(driver, manifest, office_params, (10,), db_csv_scope) == 42
    )
    assert len(captured["args"]) == 11 and all(f"${idx}" in captured["sql"] for idx in range(1, 12))
    assert "$12" not in captured["sql"]

    po_sql_stub = (
        "WITH identities AS MATERIALIZED (SELECT DISTINCT provider_system, provider_id FROM ev "
        "WHERE rev=$1 AND network_id=ANY($2::integer[])), page AS MATERIALIZED (SELECT * FROM identities)"
    )
    monkeypatch.setattr(po_read, "_page_query", AsyncMock(return_value=(po_sql_stub, [7])))
    prov_params = {"office_filters": {}, "membership_level": "provider", "access_scope_sha256": None}
    assert (
        await providers_endpoint._count_mixed_provider_union(driver, manifest, prov_params, (10,), db_csv_scope) == 42
    )
    assert len(captured["args"]) == 4
    assert (
        await providers_endpoint._count_mixed_provider_union(driver, manifest, prov_params, (10,), inactive_scope)
        is None
    )


@pytest.mark.asyncio
async def test_verify_pinned_versions_and_sync_structure_indexes(monkeypatch):
    """Cover verify_pinned_custom_versions_exist edge cases and maintenance add_indexes forwarding."""
    from db import maintenance

    await catalog_read.verify_pinned_custom_versions_exist(_ScriptedDriver(), None)
    inactive_scope = _make_scope(unfiltered=(_make_pinned(version=0, location_count=0),))
    await catalog_read.verify_pinned_custom_versions_exist(_ScriptedDriver(), inactive_scope)

    active_scope = _make_scope(unfiltered=(_make_pinned(version=2),))
    ok_driver = _ScriptedDriver(fetchval_handler=lambda _s, _a: 1)
    await catalog_read.verify_pinned_custom_versions_exist(ok_driver, active_scope)

    pruned_driver = _ScriptedDriver(fetchval_handler=lambda _s, _a: 0)
    with pytest.raises(SanicException) as pruned_err:
        await catalog_read.verify_pinned_custom_versions_exist(pruned_driver, active_scope)
    assert pruned_err.value.status_code == 409

    recorded_flags: list[bool] = []
    monkeypatch.setattr(maintenance, "inspect", lambda _c: SimpleNamespace(has_table=lambda *_a, **_kw: True))
    monkeypatch.setattr(maintenance, "_managed_schemas", lambda: ())
    monkeypatch.setattr(
        maintenance,
        "ensure_custom_networks_schema_sync",
        lambda _conn, *, include_indexes, summary: recorded_flags.append(include_indexes),
    )
    fake_conn = SimpleNamespace(execute=lambda *_a, **_kw: None)
    summary_map = {"tables": [], "columns": [], "indexes": [], "constraints": [], "skipped_columns": [], "retired": []}
    maintenance._sync_structure(fake_conn, summary_map, add_columns=False, add_indexes=False)
    maintenance._sync_structure(fake_conn, summary_map, add_columns=False, add_indexes=True)
    assert recorded_flags == [False, True]


@pytest.mark.asyncio
async def test_mixed_window_refill_and_start_offset_branches(monkeypatch):
    """Cover duplicate SQL binds, non-exhausted refill chunks, and start_offset window fetches."""
    from contextlib import nullcontext

    rewritten, compacted = providers_endpoint._compact_positional_sql("SELECT $2, $2, $5", ["a", "b", "c", "d", "e"])
    assert rewritten == "SELECT $1, $1, $2" and compacted == ["b", "e"]

    manifest = SimpleNamespace(generation_id=12)
    monkeypatch.setattr(providers_endpoint, "_provider_catalog_scope", AsyncMock(return_value=("rec", "net")))
    monkeypatch.setattr(providers_endpoint.catalog, "effective_catalog_read_scope", lambda *_a: nullcontext())
    monkeypatch.setattr(providers_endpoint, "network_address_read_scope", lambda *_a, **_kw: nullcontext(object()))
    read_offsets: list[int] = []

    async def _fake_page(_drv, _sc, params):
        read_offsets.append(params["offset"])
        return {
            "total_count": 10,
            "has_more": True,
            "providers": [_office_entry(1000000001 + params["offset"], "a" * 64)],
        }

    monkeypatch.setattr(providers_endpoint, "_read_provider_page", _fake_page)
    std_tot, std_chunk = await providers_endpoint._fetch_standard_provider_window(
        _ScriptedDriver(),
        manifest,
        {"office_filters": {}, "membership_level": "office", "access_scope_sha256": None},
        (10,),
        3,
        start_offset=2,
    )
    assert std_tot == 10 and len(std_chunk) == 1 and read_offsets == [2]

    dup_key = "a" * 64
    std_many_entries = [_office_entry(1000000001 + idx, dup_key if idx <= 1 else f"{idx:064x}") for idx in range(6)]
    custom_many_entries = [_office_entry(1000000001 + idx, dup_key if idx <= 1 else f"{idx:064x}") for idx in range(6)]

    async def _fake_std_many(_drv, _man, _p, _sids, wlim, *, start_offset=0):
        return len(std_many_entries), std_many_entries[start_offset:wlim]

    async def _fake_custom_many(_drv, _cs, query):
        return len(custom_many_entries), custom_many_entries[query.offset : query.offset + query.limit]

    monkeypatch.setattr(providers_endpoint, "_fetch_standard_provider_window", _fake_std_many)
    monkeypatch.setattr(read_scope, "read_custom_network_providers", _fake_custom_many)
    monkeypatch.setattr(providers_endpoint, "_count_mixed_provider_union", AsyncMock(return_value=6))
    refill_page = await providers_endpoint._read_custom_provider_page(
        _ScriptedDriver(),
        manifest,
        {"office_filters": {}, "membership_level": "office", "limit": 2, "offset": 0, "access_scope_sha256": None},
        (10,),
        _make_scope(selected=(_make_pinned(),)),
    )
    assert [entry["provider_id"] for entry in refill_page["providers"]] == ["1000000001", "1000000003"]
    assert refill_page["total_count"] == 6 and refill_page["has_more"] is True


@pytest.mark.asyncio
async def test_unfiltered_scope_context_and_header_branches(monkeypatch):
    """Cover missing/invalid headers, ctx=None, and existing sa_session on unfiltered custom scope."""
    from contextlib import asynccontextmanager

    from api.network_address_scope import _bind_unfiltered_custom_scope

    async with _bind_unfiltered_custom_scope(SimpleNamespace(headers={})) as none_scope:
        assert none_scope is None
    monkeypatch.setattr("api.control_auth.require_control_auth", lambda _req: None)
    with pytest.raises(InvalidUsage):
        async with _bind_unfiltered_custom_scope(SimpleNamespace(headers={CUSTOM_CLIENT_ID_HEADER: ""})):
            pytest.fail("Expected InvalidUsage for empty custom client header")
    monkeypatch.setattr(read_scope, "extract_custom_network_headers", lambda _req: ("", None, None))
    async with _bind_unfiltered_custom_scope(SimpleNamespace(headers={CUSTOM_CLIENT_ID_HEADER: "x"})) as empty_scope:
        assert empty_scope is None

    monkeypatch.setattr(read_scope, "extract_custom_network_headers", lambda _req: ("client-alpha", None, None))
    unf_scope = _make_scope(unfiltered=(_make_pinned(),))
    monkeypatch.setattr(read_scope, "resolve_custom_network_read_scope", AsyncMock(return_value=unf_scope))
    ok_session = _ScriptedDriver(fetchval_handler=lambda _s, _a: 1)

    @asynccontextmanager
    async def _reader_cm():
        yield ok_session

    monkeypatch.setattr("db.connection.db.reader_session", _reader_cm)
    no_ctx_req = SimpleNamespace(headers={CUSTOM_CLIENT_ID_HEADER: "client-alpha"})
    async with _bind_unfiltered_custom_scope(no_ctx_req) as s_no_ctx:
        assert s_no_ctx is unf_scope
    req_existing = SimpleNamespace(
        headers={CUSTOM_CLIENT_ID_HEADER: "client-alpha"}, ctx=SimpleNamespace(sa_session=ok_session)
    )
    async with _bind_unfiltered_custom_scope(req_existing) as s_existing:
        assert s_existing is unf_scope and req_existing.ctx.sa_session is ok_session
