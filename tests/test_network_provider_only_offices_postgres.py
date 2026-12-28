# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Real PostgreSQL/PostGIS integration tests for provider-only canonical network office discovery."""

from __future__ import annotations

import asyncio
import json
import os
from contextlib import asynccontextmanager, contextmanager
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest
from sanic.exceptions import NotFound
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from api import network_address_scope as scope_module
from api import provider_batch as batch_module
from api import provider_detail_network_metadata as metadata_module
from api import provider_geo_search as geo_search_module
from api.endpoint import npi as npi_endpoint
from api.network_provider_only_scope import (
    has_verified_provider_only_npis,
    has_verified_provider_only_offices,
    resolve_network_provider_only_scope,
    resolve_point_provider_only_npis,
)
from db import connection as db_connection
from db.models import (
    EntityAddressUnified,
    NPIData,
    NPIDataOtherIdentifier,
    NPIDataTaxonomy,
    NPIDataTaxonomyGroup,
    NUCCTaxonomy,
)
from process import provider_geo_search as geo_builder
from process.network_compact_layout import (
    CompactAddressRelation,
    CompactEdgeArtifact,
    CompactNetworkLayout,
    bind_compact_geo_search,
    bind_compact_network_stats,
    bind_compact_slice_contract,
)
from process.network_serving_read import PinnedNetworkServingManifest
from process.registry_network_catalog_read import RegistryNetworkCatalogError

pytestmark = [pytest.mark.asyncio, pytest.mark.provider_geo_search]

_CANDIDATE_ID = "00000000-0000-0000-0000-000000000017"
_CANDIDATE_SCHEMA = "network_candidate_00000000000000000000000000000017"
_CONTROL_SCHEMA = "control_po_test"

# Deterministic synthetic NPIs and UUIDs (all synthetic, zero real entities).
_NPI_OFFICE_AND_PO = 1000000001  # Office in 100, Pure PO in 200
_NPI_PURE_PO = 1000000002  # Pure PO in 200 only (multiple evidence rows + multi-state)
_NPI_ADDRESSLESS_PO = 1000000003  # Pure PO in 200, NPPES row only, zero offices
_NPI_MIXED_HAS_OFFICE = 1000000004  # Mixed 300: BOTH explicit office AND PO evidence
_NPI_MIXED_PO_ONLY = 1000000005  # Mixed 300: PO evidence only, zero explicit offices
_NPI_MIXED_MANUAL_OFFICE = 1000000006  # Mixed 300: custom manual office carrying real NPI + PO evidence
_NPI_NON_MEMBER = 1000000099  # High-score Chicago office, NOT in any network

_NET_OFFICE = 100
_NET_PURE_PO = 200
_NET_MIXED = 300
_NET_ARCHIVED_PO = 400

_ADDR_1_OFFICE = str(UUID(int=101))
_ADDR_1_EXTRA = str(UUID(int=102))
_ADDR_1_CUSTOM = str(UUID(int=103))
_ADDR_1_SHADOW = str(UUID(int=104))
_ADDR_2_HIGH = str(UUID(int=201))
_ADDR_2_LOW = str(UUID(int=202))
_ADDR_2_NON_PUBLIC = str(UUID(int=203))
_ADDR_2_NY = str(UUID(int=204))
_ADDR_4_OFFICE = str(UUID(int=401))
_ADDR_4_OTHER = str(UUID(int=402))
_ADDR_5_PUB = str(UUID(int=501))
_ADDR_6_MANUAL = str(UUID(int=601))
_ADDR_6_BASE = str(UUID(int=602))
_ADDR_99_PUB = str(UUID(int=901))

_LOC_1_OFFICE = "1" * 63 + "a"
_LOC_1_EXTRA = "1" * 63 + "b"
_LOC_1_CUSTOM = "1" * 63 + "c"
_LOC_1_SHADOW = "1" * 63 + "d"
_LOC_2_HIGH = "2" * 63 + "a"
_LOC_2_LOW = "2" * 63 + "b"
_LOC_2_NON_PUBLIC = "2" * 63 + "c"
_LOC_2_NY = "2" * 63 + "d"
_LOC_4_OFFICE = "4" * 63 + "a"
_LOC_4_OTHER = "4" * 63 + "b"
_LOC_5_PUB = "5" * 63 + "a"
_LOC_6_MANUAL = "6" * 63 + "a"
_LOC_6_BASE = "6" * 63 + "b"
_LOC_99_PUB = "9" * 63 + "a"

_ALL_TEST_NPIS = [
    _NPI_OFFICE_AND_PO,
    _NPI_PURE_PO,
    _NPI_ADDRESSLESS_PO,
    _NPI_MIXED_HAS_OFFICE,
    _NPI_MIXED_PO_ONLY,
    _NPI_MIXED_MANUAL_OFFICE,
    _NPI_NON_MEMBER,
]

_INSERT_COLS = [
    "location_key",
    "checksum",
    "address_precision",
    "entity_type",
    "entity_id",
    "npi",
    "address_key",
    "row_origin",
    "type",
    "first_line",
    "city_name",
    "state_name",
    "state_code",
    "postal_code",
    "zip5",
    "lat",
    "long",
    "confidence_score",
    "global_logit",
    "source_count",
    "taxonomy_array",
    "premise_key",
]


def _chicago(delta: float = 0.0) -> tuple[float, float]:
    return 41.8781 + delta, -87.6298 + delta


def _make_address_entry(spec_by_field: dict) -> dict:
    npi_val = spec_by_field["npi"]
    lat_val, long_val = spec_by_field["coords"]
    zip_val = spec_by_field.get("zip5", "60601")
    state_val = spec_by_field.get("state", "IL")
    return {
        "location_key": spec_by_field["loc"],
        "entity_type": spec_by_field.get("entity_type", "npi"),
        "entity_id": spec_by_field.get("entity_id", str(npi_val)),
        "npi": npi_val,
        "address_key": spec_by_field["addr"],
        "row_origin": spec_by_field.get("origin", "base"),
        "type": spec_by_field.get("type", "primary"),
        "first_line": spec_by_field["line"],
        "city_name": spec_by_field.get("city", "CHICAGO"),
        "state_name": state_val,
        "state_code": state_val,
        "postal_code": zip_val,
        "zip5": zip_val,
        "lat": lat_val,
        "long": long_val,
        "confidence_score": spec_by_field["score"],
        "global_logit": spec_by_field["logit"],
        "source_count": spec_by_field["src_cnt"],
        "taxonomy_array": [spec_by_field.get("tax", 1)],
        "premise_key": str(UUID(int=spec_by_field["premise"])),
    }


_BASE_ADDRESS_SPECS = (
    # NPI 1000000001: office in 100 + extra public office + shadowed public office
    dict(
        loc=_LOC_1_OFFICE,
        npi=_NPI_OFFICE_AND_PO,
        addr=_ADDR_1_OFFICE,
        line="101 N STATE ST",
        coords=_chicago(0.001),
        score=80,
        logit=1.5,
        src_cnt=3,
        premise=10101,
    ),
    dict(
        loc=_LOC_1_EXTRA,
        npi=_NPI_OFFICE_AND_PO,
        addr=_ADDR_1_EXTRA,
        origin="ptg_overlay",
        type="practice",
        line="102 N STATE ST",
        zip5="60602",
        coords=_chicago(0.002),
        score=75,
        logit=1.2,
        src_cnt=2,
        premise=10102,
    ),
    dict(
        loc=_LOC_1_SHADOW,
        npi=_NPI_OFFICE_AND_PO,
        addr=_ADDR_1_SHADOW,
        type="site",
        line="104 SHADOW ST",
        coords=_chicago(0.003),
        score=90,
        logit=2.0,
        src_cnt=3,
        premise=10104,
    ),
    # NPI 1000000002: Pure PO with high score, low score, non-public row_origin, and NY office
    dict(
        loc=_LOC_2_HIGH,
        npi=_NPI_PURE_PO,
        addr=_ADDR_2_HIGH,
        line="201 W MADISON ST",
        coords=_chicago(0.004),
        score=85,
        logit=2.1,
        src_cnt=3,
        premise=10201,
    ),
    dict(
        loc=_LOC_2_LOW,
        npi=_NPI_PURE_PO,
        addr=_ADDR_2_LOW,
        type="secondary",
        line="202 W MADISON ST",
        coords=_chicago(0.005),
        score=30,
        logit=-0.8,
        src_cnt=1,
        premise=10202,
    ),
    dict(
        loc=_LOC_2_NON_PUBLIC,
        npi=_NPI_PURE_PO,
        addr=_ADDR_2_NON_PUBLIC,
        origin="network_custom",
        type="practice",
        line="203 PRIVATE CUSTOM ST",
        coords=_chicago(0.006),
        score=92,
        logit=2.5,
        src_cnt=4,
        premise=10203,
    ),
    dict(
        loc=_LOC_2_NY,
        npi=_NPI_PURE_PO,
        addr=_ADDR_2_NY,
        type="practice",
        line="204 BROADWAY",
        city="NEW YORK",
        state="NY",
        zip5="10001",
        coords=(40.7505, -73.9934),
        score=70,
        logit=1.1,
        src_cnt=2,
        premise=10204,
    ),
    # NPI 1000000004: Mixed 300 explicit office + unlinked other public office
    dict(
        loc=_LOC_4_OFFICE,
        npi=_NPI_MIXED_HAS_OFFICE,
        addr=_ADDR_4_OFFICE,
        line="401 S WABASH AVE",
        coords=_chicago(0.007),
        score=80,
        logit=1.6,
        src_cnt=2,
        tax=2,
        premise=10401,
    ),
    dict(
        loc=_LOC_4_OTHER,
        npi=_NPI_MIXED_HAS_OFFICE,
        addr=_ADDR_4_OTHER,
        type="practice",
        line="402 S WABASH AVE",
        coords=_chicago(0.008),
        score=90,
        logit=2.3,
        src_cnt=3,
        tax=2,
        premise=10402,
    ),
    # NPI 1000000005: Mixed 300 PO-only member
    dict(
        loc=_LOC_5_PUB,
        npi=_NPI_MIXED_PO_ONLY,
        addr=_ADDR_5_PUB,
        line="501 N MICHIGAN AVE",
        coords=_chicago(0.009),
        score=75,
        logit=1.3,
        src_cnt=2,
        tax=2,
        premise=10501,
    ),
    # NPI 1000000006: Mixed 300 has manual custom office + unlinked base office (must NOT broaden)
    dict(
        loc=_LOC_6_BASE,
        npi=_NPI_MIXED_MANUAL_OFFICE,
        addr=_ADDR_6_BASE,
        type="practice",
        line="602 N CLARK ST",
        coords=_chicago(0.010),
        score=88,
        logit=2.0,
        src_cnt=3,
        tax=2,
        premise=10602,
    ),
    # NPI 1000000099: Non-member
    dict(
        loc=_LOC_99_PUB,
        npi=_NPI_NON_MEMBER,
        addr=_ADDR_99_PUB,
        line="999 NON MEMBER AVE",
        coords=_chicago(0.011),
        score=95,
        logit=2.9,
        src_cnt=5,
        premise=10999,
    ),
)

_CUSTOM_ADDRESS_SPECS = (
    # Custom-only office belonging to network 100
    dict(
        loc=_LOC_1_CUSTOM,
        npi=_NPI_OFFICE_AND_PO,
        addr=_ADDR_1_CUSTOM,
        origin="network_custom",
        type="practice",
        line="103 CUSTOM SUITE",
        coords=_chicago(0.0015),
        score=90,
        logit=2.2,
        src_cnt=3,
        premise=10103,
    ),
    # Custom shadow overriding base _LOC_1_SHADOW (not in 100 or 200 -> invisible everywhere)
    dict(
        loc=_LOC_1_SHADOW,
        npi=_NPI_OFFICE_AND_PO,
        addr=_ADDR_1_SHADOW,
        origin="network_custom",
        type="site",
        line="104 SHADOWED CUSTOM",
        coords=_chicago(0.003),
        score=90,
        logit=2.0,
        src_cnt=3,
        premise=10104,
    ),
    # Manual custom office carrying a real NPI in mixed network 300
    dict(
        loc=_LOC_6_MANUAL,
        npi=_NPI_MIXED_MANUAL_OFFICE,
        addr=_ADDR_6_MANUAL,
        entity_type="manual",
        entity_id="manual-prov-6",
        origin="network_custom",
        type="practice",
        line="601 MANUAL CLINIC",
        coords=_chicago(0.0095),
        score=82,
        logit=1.7,
        src_cnt=2,
        tax=2,
        premise=10601,
    ),
)


async def _insert_addresses(conn: asyncpg.Connection, qualified_table: str, address_entries: list[dict]) -> None:
    placeholders = ", ".join(f"${idx}" for idx in range(1, len(_INSERT_COLS) + 1))
    sql = f"INSERT INTO {qualified_table} ({', '.join(_INSERT_COLS)}) VALUES ({placeholders})"
    insert_tuples = [
        tuple(
            idx + 1 if col == "checksum" else ("street" if col == "address_precision" else address_entry[col])
            for col in _INSERT_COLS
        )
        for idx, address_entry in enumerate(address_entries)
    ]
    await conn.executemany(sql, insert_tuples)


def _build_manifest(
    *,
    base_table: str = "entity_address_unified",
    factored: bool = True,
    with_custom: bool = True,
    with_stats: bool = True,
) -> PinnedNetworkServingManifest:
    base = CompactAddressRelation("mrf", base_table)
    custom = CompactAddressRelation(_CANDIDATE_SCHEMA, "entity_address_unified") if with_custom else None
    layout = CompactNetworkLayout(
        ref_map=CompactAddressRelation(_CANDIDATE_SCHEMA, "network_slice_ref"),
        base=base,
        artifacts=(CompactEdgeArtifact(_CANDIDATE_ID, _CANDIDATE_SCHEMA),),
        custom=custom,
    )
    bind_compact_slice_contract(layout, 2, has_dict_network_ids=True)
    bind_compact_geo_search(layout, CompactAddressRelation(_CANDIDATE_SCHEMA, "network_geo_search"))
    if with_stats:
        bind_compact_network_stats(layout, _CANDIDATE_SCHEMA)
    object.__setattr__(layout, "_geo_search_has_address_scores", True)
    object.__setattr__(layout, "_geo_search_has_zip5_valid", True)
    object.__setattr__(layout, "_geo_search_has_provider_facts", True)
    object.__setattr__(layout, "_geo_search_has_source_count", True)
    object.__setattr__(layout, "_city_search", True)
    object.__setattr__(layout, "_network_search", True)
    manifest = PinnedNetworkServingManifest(17, _CANDIDATE_ID, _CANDIDATE_SCHEMA, 1, {}, 5, "a" * 64, base)
    object.__setattr__(manifest, "_compact_layout", layout)
    object.__setattr__(manifest, "_supports_location_lookup", True)
    object.__setattr__(manifest, "_factored_membership", factored)
    return manifest


async def _provision_mrf_tables(conn: asyncpg.Connection, engine) -> None:
    await conn.execute("CREATE EXTENSION IF NOT EXISTS postgis")
    await conn.execute("CREATE EXTENSION IF NOT EXISTS intarray")
    await conn.execute(
        f'CREATE SCHEMA mrf; CREATE SCHEMA tiger; CREATE SCHEMA "{_CANDIDATE_SCHEMA}"; CREATE SCHEMA "{_CONTROL_SCHEMA}";'
    )
    await conn.execute(
        "CREATE TABLE tiger.zcta5 (zcta5ce varchar(5) PRIMARY KEY, intptlat double precision, intptlon double precision); "
        "INSERT INTO tiger.zcta5 VALUES ('60601', 41.885, -87.621), ('60602', 41.883, -87.629), ('10001', 40.750, -73.997);"
    )
    # Provision mrf tables directly from SQLAlchemy models for full column parity.
    async with engine.begin() as sa_conn:
        await sa_conn.run_sync(
            lambda sync_conn: (
                EntityAddressUnified.__table__.create(sync_conn, checkfirst=True),
                NPIData.__table__.create(sync_conn, checkfirst=True),
                NPIDataTaxonomy.__table__.create(sync_conn, checkfirst=True),
                NPIDataTaxonomyGroup.__table__.create(sync_conn, checkfirst=True),
                NUCCTaxonomy.__table__.create(sync_conn, checkfirst=True),
                NPIDataOtherIdentifier.__table__.create(sync_conn, checkfirst=True),
            )
        )
    await conn.execute(
        f'CREATE TABLE "{_CANDIDATE_SCHEMA}".entity_address_unified (LIKE mrf.entity_address_unified INCLUDING ALL); '
        "CREATE TABLE mrf.entity_address_unified_retained_1 (LIKE mrf.entity_address_unified INCLUDING ALL); "
        "CREATE TABLE mrf.entity_address_result_generation ("
        "local_lineage_id uuid, local_generation bigint, origin_lineage_id uuid, origin_generation bigint); "
        "CREATE TABLE mrf.npi_result_generation ("
        "local_lineage_id uuid, local_generation bigint, origin_lineage_id uuid, origin_generation bigint);"
    )


async def _seed_mrf_and_geo_projection(conn: asyncpg.Connection) -> None:
    lineage = uuid4()
    await conn.execute("INSERT INTO mrf.entity_address_result_generation VALUES ($1, 1, $1, 1)", lineage)
    await conn.execute("INSERT INTO mrf.npi_result_generation VALUES ($1, 1, $1, 1)", lineage)
    await conn.execute(
        "INSERT INTO mrf.nucc_taxonomy (code, int_code, classification, display_name, section) VALUES "
        "('207Q00000X', 1, 'Family Medicine', 'Family Medicine Physician', 'Individual'), "
        "('208D00000X', 2, 'General Practice', 'General Practice Physician', 'Individual');"
    )
    await conn.executemany(
        "INSERT INTO mrf.npi (npi, entity_type_code, provider_first_name, provider_last_name) VALUES ($1, 1, $2, $3)",
        [
            (_NPI_OFFICE_AND_PO, "ALICE", "ALPHA"),
            (_NPI_PURE_PO, "BOB", "BRAVO"),
            (_NPI_ADDRESSLESS_PO, "CAROL", "CHARLIE"),
            (_NPI_MIXED_HAS_OFFICE, "DAVE", "DELTA"),
            (_NPI_MIXED_PO_ONLY, "EVE", "ECHO"),
            (_NPI_MIXED_MANUAL_OFFICE, "FRANK", "FOXTROT"),
            (_NPI_NON_MEMBER, "ZOE", "ZULU"),
        ],
    )
    await conn.executemany(
        "INSERT INTO mrf.npi_taxonomy (npi, checksum, healthcare_provider_taxonomy_code, healthcare_provider_primary_taxonomy_switch) "
        "VALUES ($1, $2, $3, 'Y')",
        [
            (_NPI_OFFICE_AND_PO, 1, "207Q00000X"),
            (_NPI_PURE_PO, 2, "207Q00000X"),
            (_NPI_ADDRESSLESS_PO, 3, "207Q00000X"),
            (_NPI_MIXED_HAS_OFFICE, 4, "208D00000X"),
            (_NPI_MIXED_PO_ONLY, 5, "208D00000X"),
            (_NPI_MIXED_MANUAL_OFFICE, 6, "208D00000X"),
            (_NPI_NON_MEMBER, 7, "207Q00000X"),
        ],
    )
    base_entries = [_make_address_entry(spec) for spec in _BASE_ADDRESS_SPECS]
    custom_entries = [_make_address_entry(spec) for spec in _CUSTOM_ADDRESS_SPECS]
    await _insert_addresses(conn, "mrf.entity_address_unified", base_entries)
    await _insert_addresses(conn, "mrf.entity_address_unified_retained_1", base_entries)
    await _insert_addresses(conn, f'"{_CANDIDATE_SCHEMA}".entity_address_unified', custom_entries)
    # Build live mrf.provider_geo_search_g1 while _LOC_2_NON_PUBLIC exists to prove structural exclusion.
    build_result = await geo_builder.rebuild_provider_geo_search(conn, uses_service_locations=True)
    assert build_result["status"] == "published"
    non_public_in_geo = await conn.fetchval(
        "SELECT COUNT(*) FROM mrf.provider_geo_search_g1 WHERE location_key = $1", _LOC_2_NON_PUBLIC
    )
    assert non_public_in_geo == 0


_CANDIDATE_DDL = f"""
CREATE TABLE "{_CANDIDATE_SCHEMA}".network_slice_ref (
    artifact_candidate_id uuid NOT NULL, network_id integer NOT NULL,
    office_bucket integer NOT NULL DEFAULT 0, row_count integer NOT NULL DEFAULT 0,
    office_ids integer[] NOT NULL DEFAULT '{{}}'
);
CREATE TABLE "{_CANDIDATE_SCHEMA}".network_office_dict (
    office_id integer PRIMARY KEY, location_key varchar(64) NOT NULL UNIQUE, network_ids integer[] NOT NULL
);
CREATE TABLE "{_CANDIDATE_SCHEMA}".network_set_dict (
    network_set_id integer PRIMARY KEY, network_ids integer[] NOT NULL
);
CREATE INDEX network_set_dict_network_ids_idx
    ON "{_CANDIDATE_SCHEMA}".network_set_dict USING gin (network_ids);
CREATE TABLE "{_CANDIDATE_SCHEMA}".network_office_membership (
    provider_system text COLLATE "C" NOT NULL, provider_id text COLLATE "C" NOT NULL,
    location_id text COLLATE "C" NOT NULL, network_set_id integer NOT NULL
);
CREATE INDEX network_office_membership_provider_c_set_idx
    ON "{_CANDIDATE_SCHEMA}".network_office_membership (provider_system, provider_id, network_set_id);
CREATE INDEX network_office_membership_set_provider_idx
    ON "{_CANDIDATE_SCHEMA}".network_office_membership (network_set_id, provider_system, provider_id);
CREATE TABLE "{_CANDIDATE_SCHEMA}".provider_location_binding (
    provider_system text COLLATE "C" NOT NULL, provider_id text COLLATE "C" NOT NULL,
    location_id text COLLATE "C" NOT NULL, location_key varchar(64) NOT NULL,
    entity_type varchar(32) NOT NULL, entity_id varchar(128) NOT NULL
);
CREATE TABLE "{_CANDIDATE_SCHEMA}".network_membership (
    network_id integer NOT NULL, provider_system text COLLATE "C" NOT NULL,
    provider_id text COLLATE "C" NOT NULL, location_id text COLLATE "C" NOT NULL,
    evidence_id text COLLATE "C" NOT NULL
);
CREATE TABLE "{_CANDIDATE_SCHEMA}".network_provider_only_evidence (
    network_id integer NOT NULL, provider_system text COLLATE "C" NOT NULL,
    provider_id text COLLATE "C" NOT NULL, evidence_id text COLLATE "C" NOT NULL,
    PRIMARY KEY (network_id, provider_system, provider_id, evidence_id)
);
CREATE TABLE "{_CANDIDATE_SCHEMA}".network_stats_summary (
    network_id integer PRIMARY KEY, office_npi_count integer NOT NULL DEFAULT 0,
    provider_only_npi_count integer NOT NULL DEFAULT 0
);
CREATE TABLE "{_CANDIDATE_SCHEMA}".network_geo_search (
    location_key varchar(64) PRIMARY KEY, npi bigint, inferred_npi bigint, address_key uuid,
    lat numeric(11,8), long numeric(11,8), state_name varchar, city_name varchar, type varchar(32),
    address_precision varchar(32), taxonomy_array integer[], zip5 varchar(5), postal_code varchar(20),
    confidence_score smallint, source_count integer, entity_type varchar(32), geo geography(Point, 4326),
    canonical_network_ids integer[] NOT NULL, max_network_score smallint NOT NULL DEFAULT 80,
    network_scores smallint[] NOT NULL DEFAULT '{{80}}', entity_type_code integer DEFAULT 1,
    primary_taxonomy_array integer[], npi_exists boolean NOT NULL DEFAULT true, zip5_valid boolean NOT NULL DEFAULT true
);
CREATE TABLE "{_CONTROL_SCHEMA}".registry_approved_record (
    approved_revision bigint NOT NULL, record_kind text NOT NULL,
    record_key text NOT NULL, record_json jsonb NOT NULL,
    PRIMARY KEY (approved_revision, record_kind, record_key)
);
"""

_CANDIDATE_OFFICE_SEED_SQL = f"""
INSERT INTO "{_CANDIDATE_SCHEMA}".network_slice_ref (artifact_candidate_id, network_id, office_bucket, row_count, office_ids) VALUES
    ('{_CANDIDATE_ID}'::uuid, {_NET_OFFICE}, 0, 2, ARRAY[1, 2]),
    ('{_CANDIDATE_ID}'::uuid, {_NET_MIXED}, 0, 2, ARRAY[3, 4]);
INSERT INTO "{_CANDIDATE_SCHEMA}".network_office_dict (office_id, location_key, network_ids) VALUES
    (1, '{_LOC_1_OFFICE}', ARRAY[{_NET_OFFICE}]), (2, '{_LOC_1_CUSTOM}', ARRAY[{_NET_OFFICE}]),
    (3, '{_LOC_4_OFFICE}', ARRAY[{_NET_MIXED}]), (4, '{_LOC_6_MANUAL}', ARRAY[{_NET_MIXED}]);
INSERT INTO "{_CANDIDATE_SCHEMA}".network_set_dict (network_set_id, network_ids) VALUES
    (1, ARRAY[{_NET_OFFICE}]), (2, ARRAY[{_NET_MIXED}]);
INSERT INTO "{_CANDIDATE_SCHEMA}".network_office_membership (provider_system, provider_id, location_id, network_set_id) VALUES
    ('npi', '{_NPI_OFFICE_AND_PO:010d}', '{_ADDR_1_OFFICE}', 1),
    ('npi', '{_NPI_OFFICE_AND_PO:010d}', '{_ADDR_1_CUSTOM}', 1),
    ('npi', '{_NPI_MIXED_HAS_OFFICE:010d}', '{_ADDR_4_OFFICE}', 2),
    ('manual', 'manual-prov-6', '{_ADDR_6_MANUAL}', 2);
INSERT INTO "{_CANDIDATE_SCHEMA}".provider_location_binding (provider_system, provider_id, location_id, location_key, entity_type, entity_id) VALUES
    ('npi', '{_NPI_OFFICE_AND_PO:010d}', '{_ADDR_1_OFFICE}', '{_LOC_1_OFFICE}', 'npi', '{_NPI_OFFICE_AND_PO}'),
    ('npi', '{_NPI_OFFICE_AND_PO:010d}', '{_ADDR_1_CUSTOM}', '{_LOC_1_CUSTOM}', 'npi', '{_NPI_OFFICE_AND_PO}'),
    ('npi', '{_NPI_MIXED_HAS_OFFICE:010d}', '{_ADDR_4_OFFICE}', '{_LOC_4_OFFICE}', 'npi', '{_NPI_MIXED_HAS_OFFICE}'),
    ('manual', 'manual-prov-6', '{_ADDR_6_MANUAL}', '{_LOC_6_MANUAL}', 'manual', 'manual-prov-6');
INSERT INTO "{_CANDIDATE_SCHEMA}".network_membership (network_id, provider_system, provider_id, location_id, evidence_id) VALUES
    ({_NET_OFFICE}, 'npi', '{_NPI_OFFICE_AND_PO:010d}', '{_ADDR_1_OFFICE}', 'ev-100-a'),
    ({_NET_OFFICE}, 'npi', '{_NPI_OFFICE_AND_PO:010d}', '{_ADDR_1_CUSTOM}', 'ev-100-b'),
    ({_NET_MIXED}, 'npi', '{_NPI_MIXED_HAS_OFFICE:010d}', '{_ADDR_4_OFFICE}', 'ev-300-a'),
    ({_NET_MIXED}, 'manual', 'manual-prov-6', '{_ADDR_6_MANUAL}', 'ev-300-b');
INSERT INTO "{_CANDIDATE_SCHEMA}".network_geo_search (
    location_key, npi, inferred_npi, address_key, lat, long, state_name, city_name,
    type, address_precision, taxonomy_array, zip5, postal_code, confidence_score,
    source_count, entity_type, geo, canonical_network_ids, max_network_score,
    network_scores, entity_type_code, primary_taxonomy_array, npi_exists, zip5_valid
)
SELECT src.location_key, src.npi, src.inferred_npi, src.address_key, src.lat, src.long,
       src.state_name, src.city_name, src.type, src.address_precision, src.taxonomy_array,
       src.zip5, src.postal_code, src.confidence_score, src.source_count, src.entity_type,
       Geography(ST_MakePoint(src.long::double precision, src.lat::double precision)),
       d.network_ids, src.confidence_score, ARRAY[src.confidence_score],
       1, src.taxonomy_array, true, true
  FROM "{_CANDIDATE_SCHEMA}".network_office_dict d
  JOIN (
      SELECT * FROM mrf.entity_address_unified WHERE location_key IN ('{_LOC_1_OFFICE}', '{_LOC_4_OFFICE}')
      UNION ALL
      SELECT * FROM "{_CANDIDATE_SCHEMA}".entity_address_unified WHERE location_key IN ('{_LOC_1_CUSTOM}', '{_LOC_6_MANUAL}')
  ) src ON src.location_key = d.location_key;
INSERT INTO "{_CANDIDATE_SCHEMA}".network_stats_summary (network_id, office_npi_count, provider_only_npi_count) VALUES
    ({_NET_OFFICE}, 1, 0), ({_NET_PURE_PO}, 0, 3), ({_NET_MIXED}, 2, 1), ({_NET_ARCHIVED_PO}, 0, 2);
"""


async def _seed_candidate_and_control(conn: asyncpg.Connection) -> None:
    await conn.execute(_CANDIDATE_DDL)
    for nid, archived in (
        (_NET_OFFICE, False),
        (_NET_PURE_PO, False),
        (_NET_MIXED, False),
        (_NET_ARCHIVED_PO, True),
    ):
        await conn.execute(
            f'INSERT INTO "{_CONTROL_SCHEMA}".registry_approved_record VALUES (5, $1, $2, $3::jsonb)',
            "network",
            str(nid),
            json.dumps({"network_id": nid, "archived": archived}),
        )
    await conn.execute(_CANDIDATE_OFFICE_SEED_SQL)
    await conn.executemany(
        f'INSERT INTO "{_CANDIDATE_SCHEMA}".network_provider_only_evidence '
        "(network_id, provider_system, provider_id, evidence_id) VALUES ($1, $2, $3, $4)",
        [
            (_NET_OFFICE, "npi", f"{_NPI_OFFICE_AND_PO:010d}", "ev-100-overlap"),
            (_NET_PURE_PO, "npi", f"{_NPI_OFFICE_AND_PO:010d}", "ev-200-1"),
            (_NET_PURE_PO, "npi", f"{_NPI_PURE_PO:010d}", "ev-200-2a"),
            (_NET_PURE_PO, "npi", f"{_NPI_PURE_PO:010d}", "ev-200-2b"),
            (_NET_PURE_PO, "npi", f"{_NPI_ADDRESSLESS_PO:010d}", "ev-200-3"),
            (_NET_PURE_PO, "npi", "NOT_A_NUMBER", "ev-200-bad1"),
            (_NET_PURE_PO, "npi", "12345", "ev-200-bad2"),
            (_NET_PURE_PO, "manual", f"{_NPI_NON_MEMBER:010d}", "ev-200-manual"),
            (_NET_MIXED, "npi", f"{_NPI_MIXED_HAS_OFFICE:010d}", "ev-300-4"),
            (_NET_MIXED, "npi", f"{_NPI_MIXED_PO_ONLY:010d}", "ev-300-5"),
            (_NET_MIXED, "npi", f"{_NPI_MIXED_MANUAL_OFFICE:010d}", "ev-300-6"),
            (_NET_ARCHIVED_PO, "npi", f"{_NPI_PURE_PO:010d}", "ev-400-2"),
            (_NET_ARCHIVED_PO, "npi", f"{_NPI_ADDRESSLESS_PO:010d}", "ev-400-3"),
        ],
    )


@pytest.fixture
async def po_pg(monkeypatch):
    admin_dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not admin_dsn:
        pytest.skip("provider-only PostgreSQL proof requires NETWORK_REGISTRY_TEST_DSN")
    admin_url = make_url(admin_dsn)
    assert admin_url.host in {"127.0.0.1", "localhost", "postgres"}
    database = "po_offices_" + uuid4().hex
    admin = await asyncpg.connect(admin_url.set(drivername="postgresql").render_as_string(hide_password=False))
    is_db_created = False
    conn = None
    engine = None
    try:
        await admin.execute(f'CREATE DATABASE "{database}"')
        is_db_created = True
        database_url = admin_url.set(database=database)
        conn = await asyncpg.connect(database_url.set(drivername="postgresql").render_as_string(hide_password=False))
        engine = create_async_engine(database_url.set(drivername="postgresql+asyncpg"))
        await _provision_mrf_tables(conn, engine)
        await _seed_mrf_and_geo_projection(conn)
        await _seed_candidate_and_control(conn)
        monkeypatch.setenv("HLTHPRT_NETWORK_REGISTRY_SCHEMA", _CONTROL_SCHEMA)
        monkeypatch.setenv("HLTHPRT_GEO_INCLUDE_SERVICE_LOCATIONS", "true")
        if hasattr(npi_endpoint, "_table_columns_cache"):
            npi_endpoint._table_columns_cache.clear()
        yield SimpleNamespace(
            conn=conn,
            engine=engine,
            manifest=_build_manifest(),
            retained_manifest=_build_manifest(base_table="entity_address_unified_retained_1"),
            flat_manifest=_build_manifest(factored=False),
            flat_no_custom_manifest=_build_manifest(factored=False, with_custom=False),
        )
    finally:
        if engine is not None:
            await engine.dispose()
        if conn is not None:
            await conn.close()
        if is_db_created:
            await admin.execute(f'DROP DATABASE IF EXISTS "{database}" WITH (FORCE)')
        await admin.close()


async def _scope_for(po_pg, network_ids: tuple[int, ...], *, manifest=None, check_catalog: bool = True):
    target_manifest = manifest or po_pg.manifest
    po_scope = await resolve_network_provider_only_scope(
        po_pg.conn,
        target_manifest,
        network_ids,
        approved_schema=_CONTROL_SCHEMA if check_catalog else None,
    )
    return scope_module.network_address_read_scope(
        target_manifest,
        network_ids,
        access_scope_sha256="b" * 64,
        provider_only=po_scope,
    )


def _fake_request(session, args_by_name: dict[str, str]):
    return SimpleNamespace(
        args=args_by_name,
        app=SimpleNamespace(),
        ctx=SimpleNamespace(sa_session=session),
        headers={},
        query_string="&".join(f"{k}={v}" for k, v in args_by_name.items()),
    )


async def _near_json(
    po_pg, session, network_ids: tuple[int, ...], extra_args_by_name: dict[str, str], *, manifest=None
):
    near_args_by_name = {"lat": "41.8781", "long": "-87.6298", "radius": "10", **extra_args_by_name}
    req = _fake_request(session, near_args_by_name)
    get_near_handler: Any = npi_endpoint.get_near_npi
    async with session.begin():
        with await _scope_for(po_pg, network_ids, manifest=manifest):
            resp = await get_near_handler(req)
    return json.loads(resp.body)


async def _walk_near_pages(
    po_pg, session, network_ids: tuple[int, ...], extra_args_by_name: dict[str, str], *, manifest=None
) -> list[tuple[int, str]]:
    seen_identities: list[tuple[int, str]] = []
    cursor = None
    first_total = None
    for _ in range(20):
        page_args_by_name = {"limit": "1", "include_total": "true", **extra_args_by_name}
        if cursor:
            page_args_by_name["cursor"] = cursor
        page_body = await _near_json(po_pg, session, network_ids, page_args_by_name, manifest=manifest)
        if first_total is None:
            first_total = page_body["total_count"]
        else:
            assert page_body["total_count"] == first_total
        for office_item in page_body["items"]:
            seen_identities.append((int(office_item["npi"]), str(office_item["address_key"]).lower()))
        cursor = page_body.get("next_cursor")
        if not page_body.get("has_more"):
            break
    assert len(seen_identities) == len(set(seen_identities)), f"duplicate identities: {seen_identities}"
    assert first_total == len(seen_identities)
    return seen_identities


@contextmanager
def _bound_reader_session(session):
    """Bind a test AsyncSession as the task's active Reader so read_npi_detail reuses it."""
    binding = db_connection._TransactionBinding(
        database_id=id(db_connection.db),
        owner_task=asyncio.current_task(),
        session=session,
    )
    reader_token = db_connection._READER.set(binding)
    session_token = db_connection._SESSION.set(session)
    try:
        yield
    finally:
        db_connection._SESSION.reset(session_token)
        db_connection._READER.reset(reader_token)


async def _run_managed_detail(
    po_pg, monkeypatch, network_ids: tuple[int, ...], target_npi: int, query_args_by_name: dict[str, str] | None = None
):
    monkeypatch.setattr("api.provider_profile_network_read.read_detail_directory_profile", AsyncMock(return_value=None))
    async with async_sessionmaker(po_pg.engine)() as detail_session, detail_session.begin():
        await detail_session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
        detail_session.info["api_reader_verified"] = True

        @asynccontextmanager
        async def _test_snapshot(*_args, **_kwargs):
            yield detail_session

        monkeypatch.setattr(npi_endpoint, "provider_profile_read_snapshot", _test_snapshot)
        req = _fake_request(detail_session, query_args_by_name or {})
        with _bound_reader_session(detail_session), await _scope_for(po_pg, network_ids) as scope:
            resp = await npi_endpoint.read_npi_detail(req, str(target_npi))
            detail_body = json.loads(resp.body)
            projected = await metadata_module.project_managed_collection_metadata(
                detail_session, scope.manifest, [detail_body], include_sources=False, include_evidence=False
            )
            return projected[0]


async def test_resolve_scope_classifies_postgres_shapes(po_pg):
    # Pure office (even WITH overlapping raw PO evidence!) -> None via network_stats_summary.
    assert (
        await resolve_network_provider_only_scope(
            po_pg.conn, po_pg.manifest, (_NET_OFFICE,), approved_schema=_CONTROL_SCHEMA
        )
        is None
    )
    # Archived pure PO network 400 -> blocked AT CLASSIFICATION when catalog is checked.
    assert (
        await resolve_network_provider_only_scope(
            po_pg.conn, po_pg.manifest, (_NET_ARCHIVED_PO,), approved_schema=_CONTROL_SCHEMA
        )
        is None
    )
    # Pure PO -> is_pure_provider_only + uses_live_base.
    pure = await resolve_network_provider_only_scope(
        po_pg.conn, po_pg.manifest, (_NET_PURE_PO,), approved_schema=_CONTROL_SCHEMA
    )
    assert pure is not None and pure.is_pure_provider_only and not pure.is_combined and pure.uses_live_base

    # Mixed single network -> is_combined with office=(300,) & mixed=(300,).
    mixed = await resolve_network_provider_only_scope(
        po_pg.conn, po_pg.manifest, (_NET_MIXED,), approved_schema=_CONTROL_SCHEMA
    )
    assert mixed is not None and mixed.is_combined
    assert (mixed.office_network_ids, mixed.pure_po_network_ids, mixed.mixed_network_ids) == (
        (_NET_MIXED,),
        (),
        (_NET_MIXED,),
    )
    # Multi-network (100 + 200) -> is_combined with office=(100,) & pure=(200,).
    multi = await resolve_network_provider_only_scope(
        po_pg.conn, po_pg.manifest, (_NET_OFFICE, _NET_PURE_PO), approved_schema=_CONTROL_SCHEMA
    )
    assert pure is not None and mixed is not None and multi is not None
    assert multi is not None and multi.is_combined
    assert (multi.office_network_ids, multi.pure_po_network_ids, multi.mixed_network_ids) == (
        (_NET_OFFICE,),
        (_NET_PURE_PO,),
        (),
    )


async def test_point_probes_factored_and_flat_on_postgres(po_pg):
    pure = await resolve_network_provider_only_scope(
        po_pg.conn, po_pg.manifest, (_NET_PURE_PO,), approved_schema=_CONTROL_SCHEMA
    )
    mixed = await resolve_network_provider_only_scope(
        po_pg.conn, po_pg.manifest, (_NET_MIXED,), approved_schema=_CONTROL_SCHEMA
    )
    multi = await resolve_network_provider_only_scope(
        po_pg.conn, po_pg.manifest, (_NET_OFFICE, _NET_PURE_PO), approved_schema=_CONTROL_SCHEMA
    )
    assert pure is not None and mixed is not None and multi is not None
    async with async_sessionmaker(po_pg.engine)() as session:
        assert await resolve_point_provider_only_npis(session, pure, _ALL_TEST_NPIS) == frozenset(
            {_NPI_OFFICE_AND_PO, _NPI_PURE_PO, _NPI_ADDRESSLESS_PO}
        )
        # Mixed 300 subtracts BOTH base office (4) AND custom manual office carrying real NPI (6).
        assert await resolve_point_provider_only_npis(session, mixed, _ALL_TEST_NPIS) == frozenset({_NPI_MIXED_PO_ONLY})
        assert await resolve_point_provider_only_npis(session, multi, _ALL_TEST_NPIS) == frozenset(
            {_NPI_OFFICE_AND_PO, _NPI_PURE_PO, _NPI_ADDRESSLESS_PO}
        )
    # Flat (non-factored) mixed compact fallback with custom AND without custom both execute cleanly.
    mixed_flat = await resolve_network_provider_only_scope(
        po_pg.conn, po_pg.flat_manifest, (_NET_MIXED,), approved_schema=_CONTROL_SCHEMA
    )
    assert mixed_flat is not None and not mixed_flat.is_factored_membership
    async with async_sessionmaker(po_pg.engine)() as session:
        assert await resolve_point_provider_only_npis(session, mixed_flat, _ALL_TEST_NPIS) == frozenset(
            {_NPI_MIXED_PO_ONLY}
        )
    mixed_flat_no_custom = await resolve_network_provider_only_scope(
        po_pg.conn, po_pg.flat_no_custom_manifest, (_NET_MIXED,), approved_schema=_CONTROL_SCHEMA
    )
    assert mixed_flat_no_custom is not None and mixed_flat_no_custom.custom_relation_sql is None
    async with async_sessionmaker(po_pg.engine)() as session:
        matched_no_custom = await resolve_point_provider_only_npis(session, mixed_flat_no_custom, _ALL_TEST_NPIS)
        assert _NPI_MIXED_HAS_OFFICE not in matched_no_custom and _NPI_MIXED_PO_ONLY in matched_no_custom


async def test_geo_search_pure_office_and_pure_po(po_pg):
    async with async_sessionmaker(po_pg.engine)() as session:
        office_items = await _walk_near_pages(po_pg, session, (_NET_OFFICE,), {})
        assert set(office_items) == {(_NPI_OFFICE_AND_PO, _ADDR_1_OFFICE), (_NPI_OFFICE_AND_PO, _ADDR_1_CUSTOM)}

        # Pure PO 200 default min_address_score=45 excludes low score (30), custom-only, shadowed, non-public, NY, non-member.
        pure_default = await _walk_near_pages(po_pg, session, (_NET_PURE_PO,), {})
        assert set(pure_default) == {
            (_NPI_OFFICE_AND_PO, _ADDR_1_OFFICE),
            (_NPI_OFFICE_AND_PO, _ADDR_1_EXTRA),
            (_NPI_PURE_PO, _ADDR_2_HIGH),
        }
        assert (await _near_json(po_pg, session, (_NET_PURE_PO,), {"count_only": "1"}))["rows"] == 3

        pure_all_scores = await _walk_near_pages(po_pg, session, (_NET_PURE_PO,), {"min_address_score": "0"})
        assert set(pure_all_scores) == {
            (_NPI_OFFICE_AND_PO, _ADDR_1_OFFICE),
            (_NPI_OFFICE_AND_PO, _ADDR_1_EXTRA),
            (_NPI_PURE_PO, _ADDR_2_HIGH),
            (_NPI_PURE_PO, _ADDR_2_LOW),
        }
        assert await _walk_near_pages(po_pg, session, (_NET_PURE_PO,), {"min_address_score": "85"}) == [
            (_NPI_PURE_PO, _ADDR_2_HIGH)
        ]
        assert set(await _walk_near_pages(po_pg, session, (_NET_PURE_PO,), {"min_address_sources": "3"})) == {
            (_NPI_OFFICE_AND_PO, _ADDR_1_OFFICE),
            (_NPI_PURE_PO, _ADDR_2_HIGH),
        }
        assert await _walk_near_pages(po_pg, session, (_NET_PURE_PO,), {"q": "BRAVO", "codes": "207Q00000X"}) == [
            (_NPI_PURE_PO, _ADDR_2_HIGH)
        ]


async def test_geo_search_mixed_and_combined_shapes(po_pg):
    async with async_sessionmaker(po_pg.engine)() as session:
        # Mixed 300: NPI 4 keeps _ADDR_4_OFFICE, NPI 5 gets _ADDR_5_PUB, NPI 6 keeps _ADDR_6_MANUAL.
        mixed_default = await _walk_near_pages(po_pg, session, (_NET_MIXED,), {})
        assert set(mixed_default) == {
            (_NPI_MIXED_HAS_OFFICE, _ADDR_4_OFFICE),
            (_NPI_MIXED_PO_ONLY, _ADDR_5_PUB),
            (_NPI_MIXED_MANUAL_OFFICE, _ADDR_6_MANUAL),
        }
        assert (await _near_json(po_pg, session, (_NET_MIXED,), {"count_only": "1"}))["rows"] == 3

        # Mixed 300 with min_address_score=85: neither NPI 4 (_ADDR_4_OTHER=90) nor NPI 6 (_ADDR_6_BASE=88) leaks!
        mixed_85 = await _near_json(
            po_pg, session, (_NET_MIXED,), {"min_address_score": "85", "include_total": "true", "limit": "10"}
        )
        assert mixed_85["items"] == [] and mixed_85["total_count"] == 0
        assert (await _near_json(po_pg, session, (_NET_MIXED,), {"min_address_score": "85", "count_only": "1"}))[
            "rows"
        ] == 0

        # Multi-network combined (100 + 200): exact deduplicated union.
        combined_items = await _walk_near_pages(po_pg, session, (_NET_OFFICE, _NET_PURE_PO), {})
        assert set(combined_items) == {
            (_NPI_OFFICE_AND_PO, _ADDR_1_OFFICE),
            (_NPI_OFFICE_AND_PO, _ADDR_1_CUSTOM),
            (_NPI_OFFICE_AND_PO, _ADDR_1_EXTRA),
            (_NPI_PURE_PO, _ADDR_2_HIGH),
        }
        assert (await _near_json(po_pg, session, (_NET_OFFICE, _NET_PURE_PO), {"count_only": "1"}))["rows"] == 4
        assert await _walk_near_pages(po_pg, session, (_NET_MIXED,), {"q": "ECHO", "codes": "208D00000X"}) == [
            (_NPI_MIXED_PO_ONLY, _ADDR_5_PUB)
        ]
        assert await _walk_near_pages(
            po_pg, session, (_NET_OFFICE, _NET_PURE_PO), {"q": "BRAVO", "codes": "207Q00000X"}
        ) == [(_NPI_PURE_PO, _ADDR_2_HIGH)]

        # Unresolvable zip_codes without lat/long returns empty 200 cleanly.
        req_no_coords = _fake_request(session, {"zip_codes": "99999", "limit": "10", "include_total": "true"})
        get_near_handler: Any = npi_endpoint.get_near_npi
        async with session.begin():
            with await _scope_for(po_pg, (_NET_OFFICE, _NET_PURE_PO)):
                no_coords_body = json.loads((await get_near_handler(req_no_coords)).body)
        assert no_coords_body["items"] == [] and no_coords_body["total_count"] == 0


async def test_geo_search_projection_and_retained_base(po_pg):
    async with async_sessionmaker(po_pg.engine)() as session:
        async with session.begin():
            with await _scope_for(po_pg, (_NET_PURE_PO,)):
                pub_rel = scope_module.scoped_public_base_address_relation_sql()
                live_search = await geo_search_module.request_geo_search(
                    npi_endpoint._provider_list_connection(db_connection.db, None, session),
                    pub_rel,
                    schema="mrf",
                    include_service_locations=True,
                )
                assert live_search is not None and live_search.table_sql == '"mrf".provider_geo_search_g1'
            with await _scope_for(po_pg, (_NET_OFFICE,)):
                off_rel = scope_module.scoped_address_relation_sql("mrf.entity_address_unified", location_lookup=True)
                assert (
                    await geo_search_module.request_geo_search(
                        npi_endpoint._provider_list_connection(db_connection.db, None, session),
                        off_rel,
                        schema="mrf",
                        include_service_locations=True,
                    )
                    is None
                )
            with await _scope_for(po_pg, (_NET_PURE_PO,), manifest=po_pg.retained_manifest):
                ret_rel = scope_module.scoped_public_base_address_relation_sql()
                assert (
                    await geo_search_module.request_geo_search(
                        npi_endpoint._provider_list_connection(db_connection.db, None, session),
                        ret_rel,
                        schema="mrf",
                        include_service_locations=True,
                    )
                    is None
                )
        retained_po = await resolve_network_provider_only_scope(po_pg.conn, po_pg.retained_manifest, (_NET_PURE_PO,))
        assert retained_po is not None and not retained_po.uses_live_base
        retained_items = await _walk_near_pages(po_pg, session, (_NET_PURE_PO,), {}, manifest=po_pg.retained_manifest)
        assert set(retained_items) == {
            (_NPI_OFFICE_AND_PO, _ADDR_1_OFFICE),
            (_NPI_OFFICE_AND_PO, _ADDR_1_EXTRA),
            (_NPI_PURE_PO, _ADDR_2_HIGH),
        }


async def test_list_all_providers_count_state_zip_and_grouped_counts(po_pg):
    get_all_handler: Any = npi_endpoint.get_all

    async def _all(session, network_ids: tuple[int, ...], query_args_by_name: dict[str, str]):
        req = _fake_request(session, query_args_by_name)
        async with session.begin():
            with await _scope_for(po_pg, network_ids):
                resp = await get_all_handler(req)
        return json.loads(resp.body)

    async with async_sessionmaker(po_pg.engine)() as session:
        pure_list = await _all(session, (_NET_PURE_PO,), {"limit": "20"})
        assert {int(entry["npi"]) for entry in pure_list["rows"]} == {_NPI_OFFICE_AND_PO, _NPI_PURE_PO}
        assert (await _all(session, (_NET_PURE_PO,), {"count_only": "1"}))["rows"] == 2

        ny_list = await _all(session, (_NET_PURE_PO,), {"state": "NY", "limit": "20"})
        assert [int(entry["npi"]) for entry in ny_list["rows"]] == [_NPI_PURE_PO]
        zip_list = await _all(session, (_NET_PURE_PO,), {"zip_code": "60602", "limit": "20"})
        assert [int(entry["npi"]) for entry in zip_list["rows"]] == [_NPI_OFFICE_AND_PO]

        grouped = await _all(session, (_NET_PURE_PO,), {"count_only": "1", "format": "classification"})
        assert grouped["rows"] == {"Family Medicine": 2}

        mixed_list = await _all(session, (_NET_MIXED,), {"limit": "20"})
        assert {int(entry["npi"]) for entry in mixed_list["rows"]} == {
            _NPI_MIXED_HAS_OFFICE,
            _NPI_MIXED_PO_ONLY,
            _NPI_MIXED_MANUAL_OFFICE,
        }
        mixed_page2 = await _all(session, (_NET_MIXED,), {"limit": "1", "page": "2"})
        assert [int(entry["npi"]) for entry in mixed_page2["rows"]] == [
            sorted((_NPI_MIXED_HAS_OFFICE, _NPI_MIXED_PO_ONLY, _NPI_MIXED_MANUAL_OFFICE))[1]
        ]
        mixed_il = await _all(session, (_NET_MIXED,), {"state": "IL", "limit": "20"})
        assert {int(entry["npi"]) for entry in mixed_il["rows"]} == {
            _NPI_MIXED_HAS_OFFICE,
            _NPI_MIXED_PO_ONLY,
            _NPI_MIXED_MANUAL_OFFICE,
        }
        combined_il = await _all(session, (_NET_OFFICE, _NET_PURE_PO), {"state": "IL", "limit": "20"})
        assert {int(entry["npi"]) for entry in combined_il["rows"]} == {_NPI_OFFICE_AND_PO, _NPI_PURE_PO}
        assert (await _all(session, (_NET_MIXED,), {"count_only": "1"}))["rows"] == 3
        assert (await _all(session, (_NET_MIXED,), {"count_only": "1", "min_address_score": "85"}))["rows"] == 0

        assert (await _all(session, (_NET_PURE_PO,), {"count_only": "1", "has_insurance": "1"}))["rows"] == 2
        assert (await _all(session, (_NET_OFFICE, _NET_PURE_PO), {"count_only": "1", "has_insurance": "1"}))[
            "rows"
        ] == 2

        mixed_q = await _all(session, (_NET_MIXED,), {"q": "ECHO", "codes": "208D00000X", "limit": "20"})
        assert [int(entry["npi"]) for entry in mixed_q["rows"]] == [_NPI_MIXED_PO_ONLY]
        combined_q = await _all(
            session, (_NET_OFFICE, _NET_PURE_PO), {"q": "BRAVO", "codes": "207Q00000X", "limit": "20"}
        )
        assert [int(entry["npi"]) for entry in combined_q["rows"]] == [_NPI_PURE_PO]
        assert (await _all(session, (_NET_OFFICE, _NET_PURE_PO), {"count_only": "1"}))["rows"] == 2


async def test_list_all_combined_mixed_and_po_ordered_pages(po_pg):
    """Verify combined office, pure-PO, and mixed-PO /npi/all pages preserve exact NPI order."""
    get_all_handler: Any = npi_endpoint.get_all

    async def _all(session, network_ids: tuple[int, ...], query_args_by_name: dict[str, str]):
        req = _fake_request(session, query_args_by_name)
        async with session.begin():
            with await _scope_for(po_pg, network_ids):
                resp = await get_all_handler(req)
        return json.loads(resp.body)

    async with async_sessionmaker(po_pg.engine)() as session:
        mixed_il_page2 = await _all(session, (_NET_MIXED,), {"state": "IL", "limit": "1", "page": "2"})
        assert [int(entry["npi"]) for entry in mixed_il_page2["rows"]] == [
            sorted((_NPI_MIXED_HAS_OFFICE, _NPI_MIXED_PO_ONLY, _NPI_MIXED_MANUAL_OFFICE))[1]
        ]
        mixed_ins_il = await _all(session, (_NET_MIXED,), {"state": "IL", "has_insurance": "1", "limit": "20"})
        assert {int(entry["npi"]) for entry in mixed_ins_il["rows"]} == {
            _NPI_MIXED_HAS_OFFICE,
            _NPI_MIXED_PO_ONLY,
            _NPI_MIXED_MANUAL_OFFICE,
        }
        combined_mixed_po_il = await _all(session, (_NET_MIXED, _NET_PURE_PO), {"state": "IL", "limit": "20"})
        expected_combined = sorted(
            (
                _NPI_OFFICE_AND_PO,
                _NPI_PURE_PO,
                _NPI_MIXED_HAS_OFFICE,
                _NPI_MIXED_PO_ONLY,
                _NPI_MIXED_MANUAL_OFFICE,
            )
        )
        assert [int(entry["npi"]) for entry in combined_mixed_po_il["rows"]] == expected_combined
        combined_page2 = await _all(session, (_NET_MIXED, _NET_PURE_PO), {"state": "IL", "limit": "2", "page": "2"})
        assert [int(entry["npi"]) for entry in combined_page2["rows"]] == expected_combined[2:4]


async def test_detail_pure_po_and_combined_shapes(po_pg, monkeypatch):
    # Pure PO 200 detail: NPI 2 gets _ADDR_2_HIGH and _ADDR_2_NY with network_memberships: [].
    npi2 = await _run_managed_detail(po_pg, monkeypatch, (_NET_PURE_PO,), _NPI_PURE_PO)
    addr_by_key = {addr["address_key"]: addr for addr in npi2["address_list"]}
    assert set(addr_by_key) == {_ADDR_2_HIGH, _ADDR_2_NY}
    assert all(addr["network_memberships"] == [] for addr in addr_by_key.values())

    # Strict score filter -> 200 with empty address_list.
    npi2_strict = await _run_managed_detail(
        po_pg, monkeypatch, (_NET_PURE_PO,), _NPI_PURE_PO, {"min_address_score": "95", "strict_address_score": "true"}
    )
    assert npi2_strict["address_list"] == []

    # Addressless PO member -> 200 with empty address_list; unmatched address_key -> 404; non-member -> 404.
    npi3 = await _run_managed_detail(po_pg, monkeypatch, (_NET_PURE_PO,), _NPI_ADDRESSLESS_PO)
    assert npi3["npi"] == _NPI_ADDRESSLESS_PO and npi3["address_list"] == []
    with pytest.raises(NotFound):
        await _run_managed_detail(
            po_pg, monkeypatch, (_NET_PURE_PO,), _NPI_ADDRESSLESS_PO, {"address_key": _ADDR_2_HIGH}
        )
    with pytest.raises(NotFound):
        await _run_managed_detail(po_pg, monkeypatch, (_NET_PURE_PO,), _NPI_NON_MEMBER)

    # Combined (100 + 200) detail: explicit offices carry network 100 memberships, PO fallback gets [].
    npi1_combined = await _run_managed_detail(po_pg, monkeypatch, (_NET_OFFICE, _NET_PURE_PO), _NPI_OFFICE_AND_PO)
    c1_by_key = {addr["address_key"]: addr for addr in npi1_combined["address_list"]}
    assert set(c1_by_key) == {_ADDR_1_OFFICE, _ADDR_1_CUSTOM, _ADDR_1_EXTRA}
    assert [member["network_id"] for member in c1_by_key[_ADDR_1_OFFICE]["network_memberships"]] == [_NET_OFFICE]
    assert [member["network_id"] for member in c1_by_key[_ADDR_1_CUSTOM]["network_memberships"]] == [_NET_OFFICE]
    assert c1_by_key[_ADDR_1_EXTRA]["network_memberships"] == []


async def test_detail_mixed_network_non_broadening(po_pg, monkeypatch):
    npi4 = await _run_managed_detail(po_pg, monkeypatch, (_NET_MIXED,), _NPI_MIXED_HAS_OFFICE)
    assert [addr["address_key"] for addr in npi4["address_list"]] == [_ADDR_4_OFFICE]
    assert [member["network_id"] for member in npi4["address_list"][0]["network_memberships"]] == [_NET_MIXED]

    npi5 = await _run_managed_detail(po_pg, monkeypatch, (_NET_MIXED,), _NPI_MIXED_PO_ONLY)
    assert [addr["address_key"] for addr in npi5["address_list"]] == [_ADDR_5_PUB]
    assert npi5["address_list"][0]["network_memberships"] == []

    npi6 = await _run_managed_detail(po_pg, monkeypatch, (_NET_MIXED,), _NPI_MIXED_MANUAL_OFFICE)
    assert [addr["address_key"] for addr in npi6["address_list"]] == [_ADDR_6_MANUAL]
    assert [member["network_id"] for member in npi6["address_list"][0]["network_memberships"]] == [_NET_MIXED]

    # Offset past last explicit office in mixed scope returns 200 with empty address_list (never 503).
    npi4_paged = await _run_managed_detail(
        po_pg, monkeypatch, (_NET_MIXED,), _NPI_MIXED_HAS_OFFICE, {"address_offset": "10"}
    )
    assert npi4_paged["address_list"] == []
    npi6_paged = await _run_managed_detail(
        po_pg, monkeypatch, (_NET_MIXED,), _NPI_MIXED_MANUAL_OFFICE, {"address_offset": "10"}
    )
    assert npi6_paged["address_list"] == []


async def test_mixed_zero_address_batch_filtered_office_member(po_pg):
    """Explicit-office member whose addresses fail min_address_sources stays authorized while non-members fail closed."""
    async with async_sessionmaker(po_pg.engine)() as session, session.begin():
        with await _scope_for(po_pg, (_NET_MIXED,)) as mixed_scope:
            batch_state = await batch_module._prepare_native_batch(
                [_NPI_MIXED_HAS_OFFICE, _NPI_NON_MEMBER], {"min_address_sources": "3"}, session
            )
            assert _NPI_MIXED_HAS_OFFICE in batch_state.address_members
            assert batch_state.addresses[_NPI_MIXED_HAS_OFFICE] == []
            projected = await metadata_module.project_managed_collection_metadata(
                session,
                mixed_scope.manifest,
                [{"npi": _NPI_MIXED_HAS_OFFICE, "address_list": []}],
                include_sources=False,
                include_evidence=False,
            )
            assert projected[0]["address_list"] == []
            with pytest.raises(RegistryNetworkCatalogError):
                await metadata_module.project_managed_collection_metadata(
                    session,
                    mixed_scope.manifest,
                    [{"npi": _NPI_NON_MEMBER, "address_list": []}],
                    include_sources=False,
                    include_evidence=False,
                )


async def test_managed_metadata_fail_closed_and_batch(po_pg):
    async with async_sessionmaker(po_pg.engine)() as session, session.begin():
        # Archived pure PO network 400 (even bypassed past classification) rejected for office & zero-address rows.
        with await _scope_for(po_pg, (_NET_ARCHIVED_PO,), check_catalog=False) as archived_scope:
            assert (
                await has_verified_provider_only_offices(session, archived_scope, [(_NPI_PURE_PO, _ADDR_2_HIGH)])
                is False
            )
            assert await has_verified_provider_only_npis(session, archived_scope, [_NPI_ADDRESSLESS_PO]) is False
            with pytest.raises(RegistryNetworkCatalogError):
                await metadata_module.project_managed_collection_metadata(
                    session,
                    archived_scope.manifest,
                    [{"npi": _NPI_PURE_PO, "address_key": _ADDR_2_HIGH}],
                    include_sources=False,
                    include_evidence=False,
                )
            with pytest.raises(RegistryNetworkCatalogError):
                await metadata_module.project_managed_collection_metadata(
                    session,
                    archived_scope.manifest,
                    [{"npi": _NPI_ADDRESSLESS_PO, "address_list": []}],
                    include_sources=False,
                    include_evidence=False,
                )
        with await _scope_for(po_pg, (_NET_PURE_PO,)) as pure_scope:
            for bad_entry in (
                (_NPI_OFFICE_AND_PO, _ADDR_1_CUSTOM),
                (_NPI_OFFICE_AND_PO, _ADDR_1_SHADOW),
                (_NPI_PURE_PO, _ADDR_2_NON_PUBLIC),
                (_NPI_NON_MEMBER, _ADDR_99_PUB),
                (_NPI_OFFICE_AND_PO, _ADDR_1_OFFICE, _LOC_1_CUSTOM),
            ):
                assert await has_verified_provider_only_offices(session, pure_scope, [bad_entry]) is False

    # Batch (_prepare_native_batch) admits NPI 2 + addressless NPI 3, rejects non-member 99 and locator mismatch.
    async with async_sessionmaker(po_pg.engine)() as session, session.begin():
        with await _scope_for(po_pg, (_NET_PURE_PO,)):
            batch_state = await batch_module._prepare_native_batch(
                [_NPI_PURE_PO, _NPI_ADDRESSLESS_PO, _NPI_NON_MEMBER], {}, session
            )
            assert len(batch_state.addresses[_NPI_PURE_PO]) == 2
            assert batch_state.addresses[_NPI_ADDRESSLESS_PO] == []
            assert batch_state.addresses[_NPI_NON_MEMBER] == []
            assert batch_state.address_members == frozenset({_NPI_PURE_PO, _NPI_ADDRESSLESS_PO})
            assert batch_state.details[_NPI_ADDRESSLESS_PO] is not None
            locator_state = await batch_module._prepare_native_batch(
                [_NPI_ADDRESSLESS_PO], {"address_key": _ADDR_2_HIGH}, session
            )
            assert _NPI_ADDRESSLESS_PO not in locator_state.address_members
            assert not locator_state.addresses.get(_NPI_ADDRESSLESS_PO)


async def _ensure_retained_npi_indexes(po_pg) -> None:
    await po_pg.conn.execute(
        """
        CREATE INDEX IF NOT EXISTS retained_1_npi_score_idx
            ON mrf.entity_address_unified_retained_1 (COALESCE(npi, inferred_npi))
            INCLUDE (npi, inferred_npi, entity_type, address_key)
         WHERE type IN ('primary', 'secondary', 'practice', 'site')
           AND (confidence_score IS NULL OR confidence_score >= 45);
        CREATE INDEX IF NOT EXISTS retained_1_npi_idx
            ON mrf.entity_address_unified_retained_1 (npi);
        """
    )


async def test_geo_search_retained_base_po_evidence_prefilter_parity(po_pg):
    """Verify NPI-first retained-base PO evidence prefilter at wide radius matches exact mixed/score semantics."""
    from api import network_provider_only_scope as po_scope_mod

    await _ensure_retained_npi_indexes(po_pg)
    po_scope_mod._PO_BASE_INDEX_CAPABILITIES_CACHE.clear()
    retained_mixed = await resolve_network_provider_only_scope(
        po_pg.conn, po_pg.retained_manifest, (_NET_MIXED,), approved_schema=_CONTROL_SCHEMA
    )
    assert retained_mixed is not None and not retained_mixed.uses_live_base
    assert retained_mixed.has_npi_score_index and retained_mixed.has_npi_index
    assert retained_mixed.po_raw_npi_upper_bound == 3

    expected_pairs = {
        (_NPI_MIXED_HAS_OFFICE, _ADDR_4_OFFICE),
        (_NPI_MIXED_PO_ONLY, _ADDR_5_PUB),
        (_NPI_MIXED_MANUAL_OFFICE, _ADDR_6_MANUAL),
    }
    primary_params_map = {"radius": "50", "codes": "208D00000X", "primary_only": "true", "entity_type_code": "1"}
    async with async_sessionmaker(po_pg.engine)() as session:
        wide_primary = await _walk_near_pages(
            po_pg, session, (_NET_MIXED,), primary_params_map, manifest=po_pg.retained_manifest
        )
        assert set(wide_primary) == expected_pairs

        wide_zero_score = await _walk_near_pages(
            po_pg, session, (_NET_MIXED,), {"radius": "50", "min_address_score": "0"}, manifest=po_pg.retained_manifest
        )
        assert set(wide_zero_score) == expected_pairs

        po_scope_mod._PO_BASE_INDEX_CAPABILITIES_CACHE[("mrf", "entity_address_unified_retained_1")] = (
            False,
            False,
            False,
        )
        try:
            fallback_primary = await _walk_near_pages(
                po_pg, session, (_NET_MIXED,), primary_params_map, manifest=po_pg.retained_manifest
            )
            assert set(fallback_primary) == set(wide_primary)
        finally:
            po_scope_mod._PO_BASE_INDEX_CAPABILITIES_CACHE.clear()


async def test_geo_search_retained_base_po_gated_evidence_parity(po_pg, monkeypatch):
    """Oversized PO evidence with primary taxonomy returns identical offices via the capped arm or the spatial arm."""
    from api import network_provider_only_npi as po_npi_mod
    from api import network_provider_only_scope as po_scope_mod

    await _ensure_retained_npi_indexes(po_pg)
    po_scope_mod._PO_BASE_INDEX_CAPABILITIES_CACHE.clear()
    expected_pairs = {
        (_NPI_MIXED_HAS_OFFICE, _ADDR_4_OFFICE),
        (_NPI_MIXED_PO_ONLY, _ADDR_5_PUB),
        (_NPI_MIXED_MANUAL_OFFICE, _ADDR_6_MANUAL),
    }
    primary_params_map = {"radius": "50", "codes": "208D00000X", "primary_only": "true", "entity_type_code": "1"}
    # Raw upper bound is 3: a filtered cap of 2 forces the gated plan at 50 mi; the caps pick the arm that runs.
    monkeypatch.setattr(po_npi_mod, "_PO_EVIDENCE_PREFILTER_FILTERED_MAX_ROWS", 2)
    async with async_sessionmaker(po_pg.engine)() as session:
        po_scope_mod._PO_BASE_INDEX_CAPABILITIES_CACHE[("mrf", "entity_address_unified_retained_1")] = (
            True,
            False,
            False,
        )
        try:
            native_pages = await _walk_near_pages(
                po_pg, session, (_NET_MIXED,), primary_params_map, manifest=po_pg.retained_manifest
            )
        finally:
            po_scope_mod._PO_BASE_INDEX_CAPABILITIES_CACHE.clear()
        assert set(native_pages) == expected_pairs
        for arm, narrowed_cap, raw_cap in (("evidence", 3, 10), ("narrowed-overflow", 0, 10), ("raw-overflow", 3, 1)):
            monkeypatch.setattr(po_npi_mod, "_PO_EVIDENCE_NARROWED_CAP", narrowed_cap)
            monkeypatch.setattr(po_npi_mod, "_PO_EVIDENCE_GATED_RAW_CAP", raw_cap)
            gated_pages = await _walk_near_pages(
                po_pg, session, (_NET_MIXED,), primary_params_map, manifest=po_pg.retained_manifest
            )
            assert gated_pages == native_pages, f"{arm} arm changed ordered pages"


async def _walk_uncounted_near_pages(
    po_pg, session, network_ids: tuple[int, ...], extra_args_by_name: dict[str, str], *, manifest=None
) -> list[tuple[int, str]]:
    seen_identities: list[tuple[int, str]] = []
    cursor = None
    for _ in range(20):
        page_args_by_name = {"paginate": "true", "include_total": "false", **extra_args_by_name}
        if cursor:
            page_args_by_name["cursor"] = cursor
        page_body = await _near_json(po_pg, session, network_ids, page_args_by_name, manifest=manifest)
        for office_item in page_body["items"]:
            seen_identities.append((int(office_item["npi"]), str(office_item["address_key"]).lower()))
        cursor = page_body.get("next_cursor")
        if not page_body.get("has_more"):
            break
    assert len(seen_identities) == len(set(seen_identities)), f"duplicate identities: {seen_identities}"
    return seen_identities


async def _seed_overlapping_facility_anchor(po_pg, fac_loc: str) -> None:
    fac_lat, fac_long = _chicago(0.0065)
    await po_pg.conn.execute(
        """
        INSERT INTO mrf.entity_address_unified_retained_1 (
            location_key, checksum, address_precision, entity_type, entity_id, npi, address_key,
            row_origin, type, first_line, city_name, state_name, state_code, postal_code, zip5,
            lat, long, confidence_score, global_logit, source_count, taxonomy_array, premise_key
        )
        SELECT $1, 9999, address_precision, 'facility_anchor', 'fac-4', npi, address_key,
               'base', 'site', '401 FAC ANCHOR', city_name, state_name, state_code, postal_code, zip5,
               $3, $4, confidence_score, global_logit, source_count, taxonomy_array, premise_key
          FROM mrf.entity_address_unified_retained_1
         WHERE location_key = $2
        """,
        fac_loc,
        _LOC_4_OFFICE,
        fac_lat,
        fac_long,
    )
    await po_pg.conn.execute(
        f'INSERT INTO "{_CANDIDATE_SCHEMA}".network_office_dict (office_id, location_key, network_ids) '
        f"VALUES (99, $1, ARRAY[{_NET_MIXED}])",
        fac_loc,
    )
    await po_pg.conn.execute(
        f"""
        INSERT INTO "{_CANDIDATE_SCHEMA}".network_geo_search (
            location_key, npi, inferred_npi, address_key, lat, long, state_name, city_name,
            type, address_precision, taxonomy_array, zip5, postal_code, confidence_score,
            source_count, entity_type, geo, canonical_network_ids, max_network_score,
            network_scores, entity_type_code, primary_taxonomy_array, npi_exists, zip5_valid
        )
        SELECT $1, npi, inferred_npi, address_key, $3::double precision::numeric, $4::double precision::numeric,
               state_name, city_name, 'site', address_precision, taxonomy_array, zip5, postal_code, confidence_score,
               source_count, 'facility_anchor',
               Geography(ST_MakePoint($4::double precision, $3::double precision)),
               canonical_network_ids, max_network_score, network_scores,
               entity_type_code, primary_taxonomy_array, npi_exists, zip5_valid
          FROM "{_CANDIDATE_SCHEMA}".network_geo_search
         WHERE location_key = $2
        """,
        fac_loc,
        _LOC_4_OFFICE,
        fac_lat,
        fac_long,
    )


async def test_geo_search_bounded_combined_po_and_direct_facility_lookup_parity(po_pg, monkeypatch):
    """Verify bounded combined PO geo pages and direct physical-base facility_anchor lookup match full-radius results."""
    from api import provider_geo_sql as geo_sql_mod

    bounded_hits: list[int] = []
    orig_bounded = geo_sql_mod._fetch_bounded_combined_po_batch

    async def _spied_bounded(*args, **kwargs):
        result = await orig_bounded(*args, **kwargs)
        if result is not None:
            bounded_hits.append(len(result))
        return result

    monkeypatch.setattr(geo_sql_mod, "_fetch_bounded_combined_po_batch", _spied_bounded)
    async with async_sessionmaker(po_pg.engine)() as session:
        ref_mixed = await _walk_near_pages(po_pg, session, (_NET_MIXED,), {})
        assert await _walk_uncounted_near_pages(po_pg, session, (_NET_MIXED,), {"limit": "1"}) == ref_mixed
        assert await _walk_uncounted_near_pages(po_pg, session, (_NET_MIXED,), {"limit": "2"}) == ref_mixed

        ref_multi = await _walk_near_pages(po_pg, session, (_NET_OFFICE, _NET_PURE_PO), {})
        assert (
            await _walk_uncounted_near_pages(po_pg, session, (_NET_OFFICE, _NET_PURE_PO), {"limit": "1"}) == ref_multi
        )
        assert (
            await _walk_uncounted_near_pages(po_pg, session, (_NET_OFFICE, _NET_PURE_PO), {"limit": "2"}) == ref_multi
        )
        assert bounded_hits, "expected _fetch_bounded_combined_po_batch to serve bounded combined pages"

        # Test no-custom retained layout with a closer overlapping facility_anchor row.
        await po_pg.conn.execute(
            f'DELETE FROM "{_CANDIDATE_SCHEMA}".network_geo_search WHERE location_key = $1', _LOC_6_MANUAL
        )
        await _seed_overlapping_facility_anchor(po_pg, "f" * 63 + "a")
        no_custom_manifest = _build_manifest(base_table="entity_address_unified_retained_1", with_custom=False)
        for score_args_by_name in ({}, {"min_address_score": "0"}):
            ref_no_custom = await _walk_near_pages(
                po_pg, session, (_NET_MIXED,), score_args_by_name, manifest=no_custom_manifest
            )
            bounded_no_custom = await _walk_uncounted_near_pages(
                po_pg, session, (_NET_MIXED,), {"limit": "1", **score_args_by_name}, manifest=no_custom_manifest
            )
            assert bounded_no_custom == ref_no_custom
            first_page = await _near_json(
                po_pg,
                session,
                (_NET_MIXED,),
                {"paginate": "true", "limit": "5", **score_args_by_name},
                manifest=no_custom_manifest,
            )
            assert all(office_entry["first_line"] != "401 FAC ANCHOR" for office_entry in first_page["items"])
            assert (_NPI_MIXED_HAS_OFFICE, _ADDR_4_OFFICE) in bounded_no_custom
            assert (_NPI_MIXED_PO_ONLY, _ADDR_5_PUB) in bounded_no_custom
