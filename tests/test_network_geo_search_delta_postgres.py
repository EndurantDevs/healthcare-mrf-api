# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL parity, fail-closed, and index-probe tests for incremental geo-search delta carry-forward."""

from __future__ import annotations

import hashlib
import json
import os
from contextlib import asynccontextmanager
from dataclasses import dataclass
from types import SimpleNamespace
from uuid import UUID, uuid4

import asyncpg
import pytest

from process import network_geo_search as geo_search
from process import network_geo_search_delta as geo_delta
from process import network_geo_search_office_parallel as office_parallel
from process import network_geo_search_parallel as geo_parallel
from process import network_phase_transactions as phases
from process.network_compact_layout import (
    INDEPENDENT_STORAGE,
    INDEPENDENT_STORAGE_KEY,
    CompactAddressRelation,
    CompactEdgeArtifact,
    CompactNetworkLayout,
    bind_compact_slice_contract,
)
from process.network_membership_copy import MembershipCopyTarget

_DS_ID = str(UUID(int=1))
_SCH_ID = str(UUID(int=2))
_PROD_ID = str(UUID(int=3))
_DEFAULT_GENS_BY_KEY = {"unified_address": "ua-1", "em_provider_inputs": "em-1"}


@dataclass(frozen=True, slots=True)
class _PredecessorRegistration:
    """Inputs for publishing one predecessor candidate row into a test control schema."""

    root_schema: str
    pred_schema: str
    pred_id: UUID
    pred_geo_by_field: dict[str, object]
    pred_extras_by_key: dict[str, object]
    address_artifact_by_field: dict[str, object]
    source_generations_by_key: dict[str, object]
    override_serving_by_key: dict[str, object] | None = None
    override_dataset_id: str | None = None


def _test_dsn() -> str:
    dsn = os.environ.get("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN is not configured")
    return dsn


def _pool_factory(dsn: str):
    @asynccontextmanager
    async def _factory(*, max_workers: int = 2):
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=max(1, max_workers))
        try:
            yield pool
        finally:
            await pool.close()

    return _factory


def _digest(value: object) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    ).hexdigest()


def _addr_row(
    lk: str,
    npi: int | None,
    inferred_npi: int | None,
    ids: tuple[str, str | None],
    coords: tuple[float, float, list[int] | None, str, str, str, str],
    lines: tuple[str, str | None, str | None, str, int, float, str, int, str, int],
) -> tuple[object, ...]:
    ak, prem = ids
    lat, lon, tax, row_type, state, city, zip5 = coords
    line1, line2, phone, fmt, score, logit, bkey, payers, logits, scount = lines
    return (
        lk,
        npi,
        inferred_npi,
        ak,
        prem,
        lat,
        lon,
        tax,
        row_type,
        "street",
        "base",
        state,
        city,
        zip5,
        zip5,
        None,
        None,
        line1,
        line2,
        phone,
        fmt,
        score,
        3,
        logit,
        bkey,
        payers,
        logits,
        "36061",
        scount,
        False,
    )


def _collapse_pair_rows() -> list[tuple[object, ...]]:
    """Build two alias-suite office pairs that collapse when both members are present."""
    prem1, prem2 = str(uuid4()), str(uuid4())
    ny_coords = (40.75, -73.99, [101], "practice", "NY", "New York", "10001")
    ca_coords = (37.79, -122.39, [102], "practice", "CA", "San Francisco", "94105")
    ny_logits, ca_logits = '{"payer_a":1.2,"payer_b":0.8}', '{"payer_a":1.1,"payer_b":1.1}'
    ny_a = ("100 Main St", "Ste 100", "2125550100", "100 Main St Ste 100", 82, 2.0, "bk1", 2, ny_logits, 2)
    ny_b = ("100 Main St", "Suite 100", "2125550100", "100 Main St Suite 100", 82, 2.0, "bk1", 2, ny_logits, 2)
    ca_a = ("50 Market St", "Ste 200", "4155550100", "50 Market St Ste 200", 85, 2.2, "bk2", 2, ca_logits, 2)
    ca_b = ("50 Market St", "Suite 200", "4155550100", "50 Market St Suite 200", 85, 2.2, "bk2", 2, ca_logits, 2)
    return [
        _addr_row("lk_1a", 1000000001, None, (str(uuid4()), prem1), ny_coords, ny_a),
        _addr_row("lk_1b", 1000000001, None, (str(uuid4()), prem1), ny_coords, ny_b),
        _addr_row("lk_2a", 1000000002, None, (str(uuid4()), prem2), ca_coords, ca_a),
        _addr_row("lk_2b", 1000000002, None, (str(uuid4()), prem2), ca_coords, ca_b),
    ]


def _extra_npi_rows() -> list[tuple[object, ...]]:
    return [
        _addr_row(
            "lk_3a",
            1000000003,
            None,
            (str(uuid4()), str(uuid4())),
            (40.75, -73.98, [101], "primary", "NY", "New York", "10001"),
            ("200 Oak Ave", None, "2125550200", "200 Oak Ave", 75, 1.5, "bk3", 1, '{"payer_a":1.5}', 1),
        ),
        _addr_row(
            "lk_4a",
            1000000005,
            None,
            (str(uuid4()), str(uuid4())),
            (40.76, -73.97, None, "practice", "NY", "New York", "99999"),
            ("300 Pine St", None, None, "300 Pine St", 70, 1.4, "bk4", 1, '{"payer_c":1.4}', 1),
        ),
        _addr_row(
            "lk_unk",
            1000000099,
            None,
            (str(uuid4()), str(uuid4())),
            (40.76, -73.96, None, "practice", "NY", "New York", "10001"),
            ("350 Pine St", None, None, "350 Pine St", 70, 1.3, "bk6", 1, '{"payer_c":1.3}', 1),
        ),
        _addr_row(
            "lk_null",
            None,
            1000000001,
            (str(uuid4()), None),
            (40.74, -73.99, None, "site", "NY", "New York", "10001"),
            ("400 Elm St", None, None, "400 Elm St", 65, 1.0, "bk5", 1, '{"payer_a":1.0}', 1),
        ),
    ]


async def _seed_reference_tables(conn: asyncpg.Connection, root_schema: str) -> None:
    await conn.execute(f'CREATE TABLE "{root_schema}".npi(npi bigint PRIMARY KEY, entity_type_code integer)')
    await conn.execute(
        f'CREATE TABLE "{root_schema}".npi_taxonomy('
        "npi bigint, healthcare_provider_taxonomy_code text, healthcare_provider_primary_taxonomy_switch text)"
    )
    await conn.execute(f'CREATE INDEX npi_tax_npi_idx ON "{root_schema}".npi_taxonomy (npi)')
    await conn.execute(f'CREATE TABLE "{root_schema}".nucc_taxonomy(code text PRIMARY KEY, int_code integer NOT NULL)')
    await conn.execute(
        f'CREATE TABLE "{root_schema}".npi_result_generation('
        "origin_lineage_id text NOT NULL, origin_generation integer NOT NULL, published_at text NOT NULL)"
    )
    await conn.execute(
        f"INSERT INTO \"{root_schema}\".npi_result_generation VALUES ('lin-1', 10, '2026-10-01T00:00:00Z')"
    )
    await conn.execute(
        f'CREATE TABLE "{root_schema}".reference_family_result_generation('
        "importer_id text PRIMARY KEY, origin_lineage_id text, "
        "origin_generation bigint, published_at text)"
    )
    await conn.execute(
        f'INSERT INTO "{root_schema}".reference_family_result_generation VALUES '
        "('nucc', 'nucc-lin', 3, '2026-10-01T00:00:00Z'), ('tiger', 'tiger-lin', 5, '2026-10-01T00:00:00Z')"
    )
    await conn.execute(f'CREATE TABLE "{root_schema}".zcta5(zcta5ce text PRIMARY KEY)')
    await conn.execute(f"INSERT INTO \"{root_schema}\".zcta5 VALUES ('10001'), ('94105')")
    await conn.execute(
        f'CREATE TABLE "{root_schema}".provider_directory_source(source_id text PRIMARY KEY, org_name text, api_base text)'
    )
    await conn.execute(
        f'CREATE TABLE "{root_schema}".registry_network_binding('
        "network_id integer NOT NULL, source_id text NOT NULL, "
        "archived boolean NOT NULL DEFAULT false, created_at timestamptz DEFAULT now())"
    )
    await conn.execute(
        f'INSERT INTO "{root_schema}".provider_directory_source VALUES '
        "('src_a', 'payer_a', 'https://payera.example.org/fhir'), "
        "('src_b', 'payer_b', 'https://payerb.example.org/fhir'), "
        "('src_c', 'payer_c', 'https://payerc.example.org/fhir')"
    )
    await conn.execute(
        f'INSERT INTO "{root_schema}".registry_network_binding(network_id, source_id) VALUES '
        "(10, 'src_a'), (20, 'src_b'), (30, 'src_c')"
    )
    await conn.execute(f"INSERT INTO \"{root_schema}\".nucc_taxonomy VALUES ('207Q00000X', 101), ('208D00000X', 102)")
    await conn.executemany(
        f'INSERT INTO "{root_schema}".npi VALUES ($1, $2)',
        [(1000000001, 1), (1000000002, 1), (1000000003, 2)],
    )
    await conn.executemany(
        f'INSERT INTO "{root_schema}".npi_taxonomy VALUES ($1, $2, $3)',
        [
            (1000000001, "207Q00000X", "Y"),
            (1000000002, "208D00000X", "Y"),
            (1000000003, "207Q00000X", "Y"),
            (1000000005, "207Q00000X", "Y"),
        ],
    )


async def _seed_control_and_address_world(conn: asyncpg.Connection, root_schema: str) -> None:
    """Create minimal control, address, NPI, ZCTA, reference-family, and LOO tables matching production shape."""
    await conn.execute(f'CREATE SCHEMA "{root_schema}"')
    await conn.execute(
        f'CREATE TABLE "{root_schema}".network_membership_candidate('
        "dataset_id text NOT NULL, schema_id text NOT NULL, producer_id text NOT NULL, "
        "candidate_id uuid PRIMARY KEY, schema_name text NOT NULL, state text NOT NULL, "
        "source_generations jsonb NOT NULL, validation_json jsonb)"
    )
    await conn.execute(
        f'CREATE TABLE "{root_schema}".entity_address_unified('
        "location_key text PRIMARY KEY, npi bigint, inferred_npi bigint, address_key uuid, premise_key uuid, "
        "lat double precision, long double precision, taxonomy_array integer[], type text, "
        "address_precision text, row_origin text, state_name text, city_name text, zip5 text, "
        "postal_code text, procedures_array integer[], medications_array integer[], "
        "plans_network_array integer[], aca_plan_array integer[], aca_network_array integer[], "
        "ptg_plan_array integer[], ptg_source_array integer[], group_plan_array integer[], "
        "first_line text, second_line text, telephone_number text, formatted_address text, "
        "confidence_score smallint, address_source_mask bigint, global_logit real, "
        "building_key varchar(128), distinct_payer_count integer, payer_positive_logits jsonb, "
        "county_fips text, source_count integer, is_pmb boolean)"
    )
    await conn.execute(f'CREATE INDEX eua_npi_idx ON "{root_schema}".entity_address_unified (npi)')
    await conn.execute(
        f'CREATE INDEX eua_coal_idx ON "{root_schema}".entity_address_unified (COALESCE(npi, inferred_npi))'
    )
    await _seed_reference_tables(conn, root_schema)
    await conn.executemany(
        f'INSERT INTO "{root_schema}".entity_address_unified('
        "location_key,npi,inferred_npi,address_key,premise_key,lat,long,taxonomy_array,type,"
        "address_precision,row_origin,state_name,city_name,zip5,postal_code,procedures_array,medications_array,"
        "first_line,second_line,telephone_number,formatted_address,confidence_score,address_source_mask,"
        "global_logit,building_key,distinct_payer_count,payer_positive_logits,county_fips,source_count,is_pmb"
        ") VALUES (" + ",".join(f"${idx}" for idx in range(1, 31)) + ")",
        [*_collapse_pair_rows(), *_extra_npi_rows()],
    )


async def _seed_candidate_slices(
    conn: asyncpg.Connection,
    cand_schema: str,
    candidate_id: UUID,
    office_networks_by_key: dict[str, list[int]],
) -> None:
    """Populate independent v2 network_office_dict and network_slice_ref for one candidate schema."""
    await conn.execute(f'CREATE SCHEMA "{cand_schema}"')
    await conn.execute(
        f'CREATE TABLE "{cand_schema}".network_office_dict('
        "office_id integer PRIMARY KEY, location_key text NOT NULL UNIQUE, network_ids integer[] NOT NULL)"
    )
    await conn.execute(
        f'CREATE TABLE "{cand_schema}".network_slice_ref('
        "network_id integer NOT NULL, office_bucket integer NOT NULL, artifact_candidate_id uuid NOT NULL, "
        "slice_id integer NOT NULL, row_count integer NOT NULL, content_sha256 text NOT NULL, "
        "office_ids integer[] NOT NULL, PRIMARY KEY (network_id, office_bucket))"
    )
    office_id_by_key = {lk: idx for idx, lk in enumerate(sorted(office_networks_by_key), 1)}
    await conn.executemany(
        f'INSERT INTO "{cand_schema}".network_office_dict VALUES ($1, $2, $3)',
        [(office_id_by_key[lk], lk, sorted(nets)) for lk, nets in sorted(office_networks_by_key.items())],
    )
    members_by_slice: dict[tuple[int, int], list[tuple[str, int]]] = {}
    for lk, nets in office_networks_by_key.items():
        bucket = hashlib.sha256(lk.encode()).digest()[0] & 63
        oid = office_id_by_key[lk]
        for net_id in nets:
            members_by_slice.setdefault((net_id, bucket), []).append((lk, oid))
    slice_rows = []
    for slice_idx, ((net_id, bucket), entries) in enumerate(sorted(members_by_slice.items()), 1):
        entries_sorted = sorted(entries)
        lks = [lk for lk, _oid in entries_sorted]
        oids = [oid for _lk, oid in entries_sorted]
        sha = hashlib.sha256(",".join(lks).encode()).hexdigest()
        slice_rows.append((net_id, bucket, candidate_id, slice_idx, len(oids), sha, oids))
    await conn.executemany(
        f'INSERT INTO "{cand_schema}".network_slice_ref VALUES ($1, $2, $3, $4, $5, $6, $7)',
        slice_rows,
    )


def _make_layout(
    root_schema: str, cand_schema: str, candidate_id: UUID, *, custom_table: str | None = None
) -> CompactNetworkLayout:
    custom_rel = CompactAddressRelation(root_schema, custom_table) if custom_table else None
    raw = CompactNetworkLayout(
        CompactAddressRelation(cand_schema, "network_slice_ref"),
        CompactAddressRelation(root_schema, "entity_address_unified"),
        (CompactEdgeArtifact(str(candidate_id), cand_schema),),
        custom_rel,
    )
    return bind_compact_slice_contract(raw, 2, has_dict_network_ids=True)


async def _snapshot_geo_rows(conn: asyncpg.Connection, cand_schema: str) -> dict[str, dict[str, object]]:
    rows = await conn.fetch(
        f'SELECT *, ST_AsEWKT(geo::geometry) AS _geo_wkt FROM ONLY "{cand_schema}".network_geo_search '
        "ORDER BY location_key"
    )
    result_by_key: dict[str, dict[str, object]] = {}
    for geo_row in rows:
        item_by_col = dict(geo_row)
        item_by_col.pop("geo", None)
        result_by_key[str(item_by_col["location_key"])] = item_by_col
    return result_by_key


def _address_artifact_doc(root_schema: str, local_gen: int = 1) -> dict[str, object]:
    authority_by_field: dict[str, object] = {
        "local_lineage_id": str(UUID(int=98)),
        "local_generation": local_gen,
        "origin_lineage_id": str(UUID(int=99)),
        "origin_generation": local_gen,
        "published_at": "2026-10-01T00:00:00.000000+00:00",
    }
    gen_sha = _digest(authority_by_field)
    doc_by_field: dict[str, object] = {
        "contract": "network_address_artifact.postgres.v1",
        "revision": 2,
        "namespace": {"name": root_schema},
        "table": {"schema_name": root_schema, "table_name": "entity_address_unified"},
        "retained_table": {
            "schema_name": root_schema,
            "table_name": f"entity_address_unified_retained_{gen_sha[:12]}",
        },
        "authority": authority_by_field,
        "generation_id": gen_sha,
        "alias_generation": 0,
    }
    doc_by_field["descriptor_sha256"] = _digest(doc_by_field)
    return doc_by_field


async def _register_published_predecessor(conn: asyncpg.Connection, reg: _PredecessorRegistration) -> None:
    serving_by_field = {
        "component": "compact_network_serving",
        "readiness_revision": 1,
        "ready": True,
        "slice_contract_version": 2,
        "office_dict_network_ids": True,
        "geo_search_office_key": True,
        "address_artifact": reg.address_artifact_by_field,
        "edge_artifacts": [{"candidate_id": str(reg.pred_id), "schema_name": reg.pred_schema}],
        "geo_search": reg.pred_geo_by_field,
        **reg.pred_extras_by_key,
        **(reg.override_serving_by_key or {}),
    }
    await conn.execute(
        f'INSERT INTO "{reg.root_schema}".network_membership_candidate VALUES '
        "($1,$2,$3,$4,$5,'published',$6::jsonb,$7::jsonb)",
        reg.override_dataset_id or _DS_ID,
        _SCH_ID,
        _PROD_ID,
        reg.pred_id,
        reg.pred_schema,
        json.dumps(reg.source_generations_by_key),
        json.dumps({"serving_readiness": serving_by_field}),
    )


async def _run_prepare(
    conn: asyncpg.Connection,
    dsn: str,
    root: str,
    cand_id: UUID,
    *,
    predecessor_context: geo_delta.GeoDeltaPredecessorContext | None = None,
    custom_table: str | None = None,
) -> tuple[dict[str, object], dict[str, object]]:
    cand_schema = f"network_candidate_{cand_id.hex}"
    extras_by_key: dict[str, object] = {}
    with phases.network_worker_pool_factory(_pool_factory(dsn)):
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            geo_by_field = await geo_search.prepare_network_geo_search(
                conn,
                MembershipCopyTarget(_DS_ID, _SCH_ID, _PROD_ID, str(cand_id), cand_schema),
                _make_layout(root, cand_schema, cand_id, custom_table=custom_table),
                control_schema=root,
                predecessor_context=predecessor_context,
                readiness_extras=extras_by_key,
            )
    assert geo_by_field is not None
    return geo_by_field, extras_by_key


def _patch_manifest_resolver(monkeypatch, pred_id: UUID, pred_schema: str, *, expected_gen: int | None = None) -> None:
    async def _fake_resolve(_conn, *, generation_id, control_schema=None):
        if expected_gen is not None:
            assert generation_id == expected_gen
        return SimpleNamespace(generation_id=generation_id, candidate_id=str(pred_id), schema_name=pred_schema)

    monkeypatch.setattr("process.network_serving_read.resolve_network_serving_manifest", _fake_resolve)


async def _seed_inferred_conflict_row(conn: asyncpg.Connection, root: str, location_key: str) -> None:
    ak1 = await conn.fetchval(f"SELECT address_key FROM \"{root}\".entity_address_unified WHERE location_key = 'lk_1a'")
    await conn.execute(
        f'INSERT INTO "{root}".entity_address_unified('
        "location_key,npi,inferred_npi,address_key,premise_key,lat,long,type,address_precision,row_origin,"
        "state_name,city_name,zip5,postal_code,first_line,second_line,formatted_address,confidence_score,"
        "address_source_mask,global_logit,building_key,distinct_payer_count,payer_positive_logits,source_count,is_pmb"
        ") VALUES ($1,NULL,1000000001,$2,$3,40.75,-73.99,'practice','street','base',"
        "'NY','New York','10001','10001','100 Main St','Ste 100','100 Main St Ste 100',82,3,2.0,'bk1',2,'{}'::jsonb,1,false)",
        location_key,
        ak1,
        uuid4(),
    )


def test_build_geo_delta_predecessor_context_requires_positive_int_expected_head():
    """build_geo_delta_predecessor_context accepts positive BIGINT expected_head and rejects invalid values."""
    artifact_by_field = _address_artifact_doc("mrf")
    independent_base_by_field = {
        "source_generations": {"unified_address": "ua-1", INDEPENDENT_STORAGE_KEY: INDEPENDENT_STORAGE},
    }
    ctx = geo_delta.build_geo_delta_predecessor_context(
        {**independent_base_by_field, "expected_head": 42}, artifact_by_field, "mrf"
    )
    assert ctx is not None and ctx.expected_head == 42 and ctx.control_schema == "mrf"
    for bad_head in (None, 0, -1, True, "42", "gen-1", 2**63):
        assert (
            geo_delta.build_geo_delta_predecessor_context(
                {**independent_base_by_field, "expected_head": bad_head}, artifact_by_field, "mrf"
            )
            is None
        )
    assert (
        geo_delta.build_geo_delta_predecessor_context(
            {"source_generations": {"unified_address": "ua-1"}, "expected_head": 42}, artifact_by_field, "mrf"
        )
        is None
    )


def _assert_delta_36_col_expectations(delta_rows_by_key, full_rows_by_key) -> None:
    assert delta_rows_by_key == full_rows_by_key
    assert delta_rows_by_key["lk_1a"]["shares_office"] is True and delta_rows_by_key["lk_2a"]["shares_office"] is False
    assert delta_rows_by_key["lk_4a"]["npi_exists"] is False
    assert delta_rows_by_key["lk_4a"]["primary_taxonomy_array"] == [101]
    assert delta_rows_by_key["lk_unk"]["npi_exists"] is False
    assert delta_rows_by_key["lk_unk"]["primary_taxonomy_array"] is None


@pytest.mark.asyncio
async def test_delta_carry_forward_matches_full_build_across_all_36_columns(monkeypatch):
    """Delta carry-forward matches full rebuild bit-for-bit across collapse, LOO, taxonomy-only, and unknown NPIs."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    root = f"geo_delta_{uuid4().hex[:8]}"
    pred_id, delta_id, full_id = uuid4(), uuid4(), uuid4()
    pred_schema, delta_schema, full_schema = (
        f"network_candidate_{pred_id.hex}",
        f"network_candidate_{delta_id.hex}",
        f"network_candidate_{full_id.hex}",
    )
    artifact_by_field = _address_artifact_doc(root)
    try:
        await _seed_control_and_address_world(conn, root)
        gen1_by_key = {"lk_1a": [10, 20], "lk_2a": [10], "lk_2b": [20], "lk_3a": [10, 20], "lk_null": [10]}
        gen2_by_key = {
            "lk_1a": [10, 20],
            "lk_1b": [20],
            "lk_2a": [10],
            "lk_3a": [10],
            "lk_4a": [30],
            "lk_unk": [30],
            "lk_null": [10],
        }
        await _seed_candidate_slices(conn, pred_schema, pred_id, gen1_by_key)
        await _seed_candidate_slices(conn, delta_schema, delta_id, gen2_by_key)
        await _seed_candidate_slices(conn, full_schema, full_id, gen2_by_key)

        pred_geo_by_field, pred_extras_by_key = await _run_prepare(conn, dsn, root, pred_id)
        pred_rows_by_key = await _snapshot_geo_rows(conn, pred_schema)
        assert pred_rows_by_key["lk_1a"]["shares_office"] is False
        assert pred_rows_by_key["lk_2a"]["shares_office"] is True
        assert pred_extras_by_key["geo_search_ref_generations"] == {
            "nucc": ["nucc-lin", 3, "2026-10-01T00:00:00Z"],
            "tiger": ["tiger-lin", 5, "2026-10-01T00:00:00Z"],
        }
        reg = _PredecessorRegistration(
            root, pred_schema, pred_id, pred_geo_by_field, pred_extras_by_key, artifact_by_field, _DEFAULT_GENS_BY_KEY
        )
        await _register_published_predecessor(conn, reg)
        await conn.execute(f"UPDATE \"{root}\".registry_network_binding SET source_id = 'src_b' WHERE network_id = 10")
        _patch_manifest_resolver(monkeypatch, pred_id, pred_schema, expected_gen=7)
        pred_ctx = geo_delta.GeoDeltaPredecessorContext(7, _DEFAULT_GENS_BY_KEY, artifact_by_field, root)
        _, delta_extras_by_key = await _run_prepare(conn, dsn, root, delta_id, predecessor_context=pred_ctx)
        _, full_extras_by_key = await _run_prepare(conn, dsn, root, full_id)

        assert delta_extras_by_key["geo_search_delta_chain_depth"] == 1
        assert full_extras_by_key["geo_search_delta_chain_depth"] == 0
        assert delta_extras_by_key["geo_search_loo_plan"] == full_extras_by_key["geo_search_loo_plan"]
        _assert_delta_36_col_expectations(
            await _snapshot_geo_rows(conn, delta_schema), await _snapshot_geo_rows(conn, full_schema)
        )
    finally:
        for schema_name in (delta_schema, full_schema, pred_schema, root):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_delta_noop_pure_addition_and_pure_removal(monkeypatch):
    """Zero-diff, pure-addition (exclude=None), and pure-removal (recompute=0) all match predecessor/full parity."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    root = f"geo_dmodes_{uuid4().hex[:8]}"
    pred_id, noop_id, add_id, rem_id, add_full_id = uuid4(), uuid4(), uuid4(), uuid4(), uuid4()
    schemas_by_key = {
        "pred": f"network_candidate_{pred_id.hex}",
        "noop": f"network_candidate_{noop_id.hex}",
        "add": f"network_candidate_{add_id.hex}",
        "rem": f"network_candidate_{rem_id.hex}",
        "add_full": f"network_candidate_{add_full_id.hex}",
    }
    artifact_by_field = _address_artifact_doc(root)
    try:
        await _seed_control_and_address_world(conn, root)
        gen1_by_key = {"lk_1a": [10], "lk_3a": [10, 20], "lk_null": [10]}
        add_by_key = {**gen1_by_key, "lk_4a": [30]}
        await _seed_candidate_slices(conn, schemas_by_key["pred"], pred_id, gen1_by_key)
        await _seed_candidate_slices(conn, schemas_by_key["noop"], noop_id, gen1_by_key)
        await _seed_candidate_slices(conn, schemas_by_key["add"], add_id, add_by_key)
        await _seed_candidate_slices(conn, schemas_by_key["add_full"], add_full_id, add_by_key)
        await _seed_candidate_slices(conn, schemas_by_key["rem"], rem_id, {"lk_1a": [10], "lk_3a": [10, 20]})
        pred_geo_by_field, pred_extras_by_key = await _run_prepare(conn, dsn, root, pred_id)
        await _register_published_predecessor(
            conn,
            _PredecessorRegistration(
                root,
                schemas_by_key["pred"],
                pred_id,
                pred_geo_by_field,
                pred_extras_by_key,
                artifact_by_field,
                _DEFAULT_GENS_BY_KEY,
            ),
        )
        _patch_manifest_resolver(monkeypatch, pred_id, schemas_by_key["pred"])
        pred_ctx = geo_delta.GeoDeltaPredecessorContext(1, _DEFAULT_GENS_BY_KEY, artifact_by_field, root)

        _, noop_extras_by_key = await _run_prepare(conn, dsn, root, noop_id, predecessor_context=pred_ctx)
        assert noop_extras_by_key["geo_search_delta_chain_depth"] == 1
        assert await _snapshot_geo_rows(conn, schemas_by_key["noop"]) == await _snapshot_geo_rows(
            conn, schemas_by_key["pred"]
        )
        _, add_extras_by_key = await _run_prepare(conn, dsn, root, add_id, predecessor_context=pred_ctx)
        await _run_prepare(conn, dsn, root, add_full_id)
        assert add_extras_by_key["geo_search_delta_chain_depth"] == 1
        assert await _snapshot_geo_rows(conn, schemas_by_key["add"]) == await _snapshot_geo_rows(
            conn, schemas_by_key["add_full"]
        )
        _, rem_extras_by_key = await _run_prepare(conn, dsn, root, rem_id, predecessor_context=pred_ctx)
        assert rem_extras_by_key["geo_search_delta_chain_depth"] == 1
        assert set(await _snapshot_geo_rows(conn, schemas_by_key["rem"])) == {"lk_1a", "lk_3a"}
    finally:
        for schema_name in (*schemas_by_key.values(), root):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_delta_fail_closed_dropped_pred_and_unmocked_manifest_and_drift(monkeypatch):
    """Unmocked missing manifest, dropped pred table/schema, scope mismatch, and ref drift fail closed cleanly."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    root = f"geo_dfail_{uuid4().hex[:8]}"
    pred_id, cand_id = uuid4(), uuid4()
    pred_schema, cand_schema = f"network_candidate_{pred_id.hex}", f"network_candidate_{cand_id.hex}"
    artifact_by_field = _address_artifact_doc(root)
    try:
        await _seed_control_and_address_world(conn, root)
        gen1_by_key = {"lk_1a": [10], "lk_3a": [10, 20]}
        await _seed_candidate_slices(conn, pred_schema, pred_id, gen1_by_key)
        await _seed_candidate_slices(conn, cand_schema, cand_id, gen1_by_key)
        pred_ctx = geo_delta.GeoDeltaPredecessorContext(1, _DEFAULT_GENS_BY_KEY, artifact_by_field, root)

        _, unmocked_extras_by_key = await _run_prepare(conn, dsn, root, cand_id, predecessor_context=pred_ctx)
        assert unmocked_extras_by_key["geo_search_delta_chain_depth"] == 0
        pred_geo_by_field, pred_extras_by_key = await _run_prepare(conn, dsn, root, pred_id)
        await _register_published_predecessor(
            conn,
            _PredecessorRegistration(
                root,
                pred_schema,
                pred_id,
                pred_geo_by_field,
                pred_extras_by_key,
                artifact_by_field,
                _DEFAULT_GENS_BY_KEY,
                override_dataset_id=str(UUID(int=999)),
            ),
        )
        _patch_manifest_resolver(monkeypatch, pred_id, pred_schema)
        _, scope_extras_by_key = await _run_prepare(conn, dsn, root, cand_id, predecessor_context=pred_ctx)
        assert scope_extras_by_key["geo_search_delta_chain_depth"] == 0

        await conn.execute(
            f'UPDATE "{root}".network_membership_candidate SET dataset_id = $1 WHERE candidate_id = $2', _DS_ID, pred_id
        )
        await conn.execute(
            f"UPDATE \"{root}\".reference_family_result_generation SET origin_generation = 4 WHERE importer_id = 'nucc'"
        )
        _, ref_extras_by_key = await _run_prepare(conn, dsn, root, cand_id, predecessor_context=pred_ctx)
        assert ref_extras_by_key["geo_search_delta_chain_depth"] == 0
        await conn.execute(
            f"UPDATE \"{root}\".reference_family_result_generation SET origin_generation = 3 WHERE importer_id = 'nucc'"
        )
        await conn.execute(f'DROP TABLE "{pred_schema}".network_geo_search')
        _, drop_tbl_extras_by_key = await _run_prepare(conn, dsn, root, cand_id, predecessor_context=pred_ctx)
        assert drop_tbl_extras_by_key["geo_search_delta_chain_depth"] == 0
        await conn.execute(f'DROP SCHEMA "{pred_schema}" CASCADE')
        _, drop_sch_extras_by_key = await _run_prepare(conn, dsn, root, cand_id, predecessor_context=pred_ctx)
        assert drop_sch_extras_by_key["geo_search_delta_chain_depth"] == 0
    finally:
        for schema_name in (cand_schema, pred_schema, root):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


async def _assert_midbuild_loo_and_npi_rotation(conn, dsn, root, cand_id, pred_ctx, monkeypatch):
    from process import network_geo_search_loo as geo_loo

    orig_staged_loo = geo_loo._resolve_staged_loo_context
    mutated_loo_flags = [False]

    async def _mutate_loo_once(connection, *args, **kwargs):
        if not mutated_loo_flags[0]:
            mutated_loo_flags[0] = True
            await connection.execute(
                f"UPDATE \"{root}\".registry_network_binding SET source_id = 'src_c' WHERE network_id = 10"
            )
        return await orig_staged_loo(connection, *args, **kwargs)

    monkeypatch.setattr(geo_loo, "_resolve_staged_loo_context", _mutate_loo_once)
    _, loo_extras_by_key = await _run_prepare(conn, dsn, root, cand_id, predecessor_context=pred_ctx)
    assert mutated_loo_flags[0] is True and loo_extras_by_key["geo_search_delta_chain_depth"] == 0
    monkeypatch.setattr(geo_loo, "_resolve_staged_loo_context", orig_staged_loo)

    orig_confirm = geo_loo._confirm_consistent_npi_input
    rotated_npi_flags = [False]

    async def _rotate_npi_once(connection, enrichment, expected_before, **kwargs):
        if not rotated_npi_flags[0]:
            rotated_npi_flags[0] = True
            await connection.execute(f'UPDATE "{root}".npi_result_generation SET origin_generation = 12')
            return {"origin_lineage_id": "lin-1", "origin_generation": 12, "published_at": "2026-10-01T00:00:00Z"}
        return await orig_confirm(connection, enrichment, expected_before, **kwargs)

    monkeypatch.setattr(geo_loo, "_confirm_consistent_npi_input", _rotate_npi_once)
    rot_geo_by_field, rot_extras_by_key = await _run_prepare(conn, dsn, root, cand_id, predecessor_context=pred_ctx)
    assert rotated_npi_flags[0] is True and rot_extras_by_key["geo_search_delta_chain_depth"] == 0
    assert rot_geo_by_field["npi_input"]["origin_generation"] == 12


@pytest.mark.asyncio
async def test_delta_fail_closed_midbuild_loo_drift_and_npi_rotation(monkeypatch):
    """Mid-build LOO binding mutation, chain-depth limit, seed bailout, and NPI rotation fail closed cleanly."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    root = f"geo_dguard_{uuid4().hex[:8]}"
    pred_id, cand_id = uuid4(), uuid4()
    pred_schema, cand_schema = f"network_candidate_{pred_id.hex}", f"network_candidate_{cand_id.hex}"
    artifact_by_field = _address_artifact_doc(root)
    try:
        await _seed_control_and_address_world(conn, root)
        await _seed_candidate_slices(conn, pred_schema, pred_id, {"lk_1a": [10], "lk_3a": [10, 20]})
        await _seed_candidate_slices(conn, cand_schema, cand_id, {"lk_1a": [10, 20], "lk_3a": [10]})
        pred_geo_by_field, pred_extras_by_key = await _run_prepare(conn, dsn, root, pred_id)
        reg = _PredecessorRegistration(
            root,
            pred_schema,
            pred_id,
            pred_geo_by_field,
            pred_extras_by_key,
            artifact_by_field,
            _DEFAULT_GENS_BY_KEY,
            override_serving_by_key={"geo_search_delta_chain_depth": geo_delta.DELTA_CHAIN_MAX_DEPTH},
        )
        await _register_published_predecessor(conn, reg)
        _patch_manifest_resolver(monkeypatch, pred_id, pred_schema)
        pred_ctx = geo_delta.GeoDeltaPredecessorContext(1, _DEFAULT_GENS_BY_KEY, artifact_by_field, root)

        _, depth_extras_by_key = await _run_prepare(conn, dsn, root, cand_id, predecessor_context=pred_ctx)
        assert depth_extras_by_key["geo_search_delta_chain_depth"] == 0
        await conn.execute(
            f'UPDATE "{root}".network_membership_candidate '
            "SET validation_json = jsonb_set(validation_json, '{serving_readiness,geo_search_delta_chain_depth}', '0'::jsonb) "
            "WHERE candidate_id = $1",
            pred_id,
        )
        monkeypatch.setattr(geo_delta, "_SEED_BAILOUT_FLOOR", 0)
        monkeypatch.setattr(geo_delta, "_SEED_BAILOUT_RATIO", 0.0)
        _, bail_extras_by_key = await _run_prepare(conn, dsn, root, cand_id, predecessor_context=pred_ctx)
        assert bail_extras_by_key["geo_search_delta_chain_depth"] == 0
        monkeypatch.setattr(geo_delta, "_SEED_BAILOUT_FLOOR", 100_000)
        monkeypatch.setattr(geo_delta, "_SEED_BAILOUT_RATIO", 0.20)
        await _assert_midbuild_loo_and_npi_rotation(conn, dsn, root, cand_id, pred_ctx, monkeypatch)
    finally:
        for schema_name in (cand_schema, pred_schema, root):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_delta_custom_carrier_unmasking_inferred_npi_conflict_witness(monkeypatch):
    """Removing a custom carrier that masked a base inferred_npi conflict witness un-collapses siblings bit-for-bit."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    root = f"geo_dcust_{uuid4().hex[:8]}"
    pred_id, delta_id, full_id = uuid4(), uuid4(), uuid4()
    pred_schema = f"network_candidate_{pred_id.hex}"
    delta_schema = f"network_candidate_{delta_id.hex}"
    full_schema = f"network_candidate_{full_id.hex}"
    artifact_by_field = _address_artifact_doc(root)
    try:
        await _seed_control_and_address_world(conn, root)
        await _seed_inferred_conflict_row(conn, root, "lk_inf_conf")
        await conn.execute(
            f'CREATE TABLE "{root}".pred_custom (LIKE "{root}".entity_address_unified INCLUDING DEFAULTS)'
        )
        await conn.execute(f'ALTER TABLE "{root}".pred_custom ADD PRIMARY KEY (location_key)')
        await conn.execute(
            f'INSERT INTO "{root}".pred_custom SELECT * FROM "{root}".entity_address_unified WHERE location_key = \'lk_inf_conf\''
        )
        await conn.execute(
            f"UPDATE \"{root}\".pred_custom SET npi = NULL, inferred_npi = NULL, row_origin = 'network_custom' WHERE location_key = 'lk_inf_conf'"
        )
        offices_by_key = {"lk_1a": [10], "lk_1b": [20], "lk_3a": [10, 20]}
        for schema_name, cid in ((pred_schema, pred_id), (delta_schema, delta_id), (full_schema, full_id)):
            await _seed_candidate_slices(conn, schema_name, cid, offices_by_key)

        pred_geo_by_field, pred_extras_by_key = await _run_prepare(conn, dsn, root, pred_id, custom_table="pred_custom")
        assert (await _snapshot_geo_rows(conn, pred_schema))["lk_1a"]["shares_office"] is True
        await _register_published_predecessor(
            conn,
            _PredecessorRegistration(
                root,
                pred_schema,
                pred_id,
                pred_geo_by_field,
                pred_extras_by_key,
                artifact_by_field,
                _DEFAULT_GENS_BY_KEY,
            ),
        )
        _patch_manifest_resolver(monkeypatch, pred_id, pred_schema)
        pred_ctx = geo_delta.GeoDeltaPredecessorContext(1, _DEFAULT_GENS_BY_KEY, artifact_by_field, root)
        _, delta_extras_by_key = await _run_prepare(conn, dsn, root, delta_id, predecessor_context=pred_ctx)
        await _run_prepare(conn, dsn, root, full_id)
        assert delta_extras_by_key["geo_search_delta_chain_depth"] == 1
        delta_rows_by_key = await _snapshot_geo_rows(conn, delta_schema)
        assert delta_rows_by_key == await _snapshot_geo_rows(conn, full_schema)
        assert delta_rows_by_key["lk_1a"]["shares_office"] is False
    finally:
        for schema_name in (delta_schema, full_schema, pred_schema, root):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


def test_index_worker_pool_and_memory_budget_settings():
    """Geo-search LPT jobs use 6 workers, 4GB GIN, and 2GB GiST + 64GB effective_cache_size."""
    assert geo_parallel._INDEX_WORKER_COUNT == 6
    jobs = geo_parallel.lpt_geo_index_jobs(
        '"cand"."network_geo_search"',
        table_name="network_geo_search",
        predicate="lat IS NOT NULL",
        default_min_score=45,
        default_score_index="network_geo_search_gn_def45",
        taxonomy_score_index="network_geo_search_gn_tax_def45",
        city_index="network_geo_search_city_page",
        network_index="network_geo_search_networks",
    )
    settings_by_name = {job.name: dict(job.extra_settings) for job in jobs}
    assert settings_by_name["network_geo_search_networks"]["maintenance_work_mem"] == "4GB"
    for gist_name in ("network_geo_search_gn", "network_geo_search_gn_def45", "network_geo_search_gn_tax_def45"):
        assert settings_by_name[gist_name]["maintenance_work_mem"] == "2GB"
        assert settings_by_name[gist_name]["effective_cache_size"] == "64GB"


def _extract_rels(root: str, tag: str) -> office_parallel.OfficeExtractRelations:
    return office_parallel.OfficeExtractRelations(
        f'"{root}".raw_npis',
        f'"{root}".raw_sites',
        f'"{root}".vis_aks',
        f'"{root}".visible_on_raw',
        f'"{root}".sv_dedup_{tag}',
        f'"{root}".site_rows_{tag}',
        f'"{root}".conflict_{tag}',
    )


async def _fetch_ordered_rows(conn: asyncpg.Connection, table_sql: str, order_by: str) -> list[dict[str, object]]:
    return [dict(item) for item in await conn.fetch(f"SELECT * FROM {table_sql} ORDER BY {order_by}")]


async def _compare_probe_vs_serial_extract(conn: asyncpg.Connection, root: str, *, has_custom: bool) -> None:
    """Assert index-probe extraction matches serial extraction on both site_rows and conflict_witnesses."""
    custom_rel = CompactAddressRelation(root, "custom_addr") if has_custom else None
    extract_columns = frozenset(
        {"npi", "inferred_npi", "row_origin", "confidence_score", "first_line", "second_line", "premise_key"}
    )
    probe_inputs = office_parallel.OfficeExtractInputs(
        CompactNetworkLayout(
            CompactAddressRelation(root, "network_slice_ref"),
            CompactAddressRelation(root, "entity_address_unified"),
            (),
            custom_rel,
        ),
        extract_columns,
        extract_columns,
        has_custom,
    )
    suffix = int(has_custom)
    async with conn.transaction():
        await office_parallel.extract_office_sources(conn, probe_inputs, _extract_rels(root, f"p_{suffix}"))
    orig_max = office_parallel._INDEX_PROBE_MAX_RAW_NPIS
    try:
        office_parallel._INDEX_PROBE_MAX_RAW_NPIS = 0
        async with conn.transaction():
            await office_parallel.extract_office_sources(conn, probe_inputs, _extract_rels(root, f"s_{suffix}"))
    finally:
        office_parallel._INDEX_PROBE_MAX_RAW_NPIS = orig_max
    probe_sites = await _fetch_ordered_rows(conn, f'"{root}".site_rows_p_{suffix}', "location_key")
    serial_sites = await _fetch_ordered_rows(conn, f'"{root}".site_rows_s_{suffix}', "location_key")
    probe_conflicts = await _fetch_ordered_rows(conn, f'"{root}".conflict_p_{suffix}', "npi, address_key")
    serial_conflicts = await _fetch_ordered_rows(conn, f'"{root}".conflict_s_{suffix}', "npi, address_key")
    assert len(probe_sites) == 2 and probe_sites == serial_sites
    assert len(probe_conflicts) == 1 and probe_conflicts == serial_conflicts
    if has_custom:
        assert {site["location_key"]: site["second_line"] for site in probe_sites}["lk_1b"] == "Ste 100A"


@pytest.mark.asyncio
async def test_office_extract_index_probe_fast_path_matches_wave_extract():
    """Index-probe office extraction short-circuits empty raw_npis and matches serial sites + conflicts with custom."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    root = f"geo_probe_idx_{uuid4().hex[:8]}"
    try:
        await _seed_control_and_address_world(conn, root)
        assert await office_parallel._has_effective_npi_btree_index(
            conn, f'"{root}".entity_address_unified', frozenset({"npi", "inferred_npi"})
        )
        await conn.execute(f'CREATE UNLOGGED TABLE "{root}".raw_npis(npi bigint)')
        await conn.execute(f'CREATE UNLOGGED TABLE "{root}".raw_sites(npi bigint, premise_key uuid)')
        await conn.execute(f'CREATE UNLOGGED TABLE "{root}".vis_aks(npi bigint, address_key uuid, premise_key uuid)')
        await conn.execute(f'CREATE UNLOGGED TABLE "{root}".visible_on_raw(location_key text, is_multi_vis_ak boolean)')
        empty_rels = office_parallel.OfficeExtractRelations(
            f'"{root}".raw_npis',
            f'"{root}".raw_sites',
            f'"{root}".vis_aks',
            f'"{root}".visible_on_raw',
            f'"{root}".sv_dedup',
            f'"{root}".site_rows',
            f'"{root}".conflict_witnesses',
        )
        empty_inputs = office_parallel.OfficeExtractInputs(
            CompactNetworkLayout(
                CompactAddressRelation(root, "network_slice_ref"),
                CompactAddressRelation(root, "entity_address_unified"),
                (),
            ),
            frozenset({"npi", "inferred_npi", "row_origin", "confidence_score", "first_line", "second_line"}),
            frozenset(),
            False,
        )
        async with conn.transaction():
            await office_parallel.extract_office_sources(conn, empty_inputs, empty_rels)
        assert await conn.fetchval(f'SELECT count(*) FROM "{root}".site_rows') == 0

        prem1, ak1 = await conn.fetchrow(
            f"SELECT premise_key, address_key FROM \"{root}\".entity_address_unified WHERE location_key = 'lk_1a'"
        )
        await _seed_inferred_conflict_row(conn, root, "lk_cw")
        await conn.execute(
            f'CREATE TABLE "{root}".custom_addr (LIKE "{root}".entity_address_unified INCLUDING DEFAULTS)'
        )
        await conn.execute(f'ALTER TABLE "{root}".custom_addr ADD PRIMARY KEY (location_key)')
        await conn.execute(
            f'INSERT INTO "{root}".custom_addr SELECT * FROM "{root}".entity_address_unified WHERE location_key = \'lk_1b\''
        )
        await conn.execute(
            f"UPDATE \"{root}\".custom_addr SET second_line = 'Ste 100A', row_origin = 'network_custom' WHERE location_key = 'lk_1b'"
        )
        await conn.execute(f'INSERT INTO "{root}".raw_npis VALUES (1000000001)')
        await conn.execute(f'INSERT INTO "{root}".raw_sites VALUES (1000000001, $1)', prem1)
        await conn.execute(f'INSERT INTO "{root}".vis_aks VALUES (1000000001, $1, $2)', ak1, prem1)
        await conn.execute(f"INSERT INTO \"{root}\".visible_on_raw VALUES ('lk_1a', false), ('lk_1b', false)")
        await _compare_probe_vs_serial_extract(conn, root, has_custom=False)
        await _compare_probe_vs_serial_extract(conn, root, has_custom=True)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{root}" CASCADE')
        await conn.close()


def test_changed_loo_network_ids_multi_parent_and_cardinality_semantics():
    """Single-parent payer growth does not invalidate sibling networks; multi-parent cardinality drift does."""
    pred_by_field = {
        "v": 1,
        "has_plan": True,
        "has_inline_logits": True,
        "direct": [["payer_a", [10, 20]], ["payer_b", [20, 30]]],
        "fallback": [["payer_c", [40]]],
    }
    curr_multi_by_field = {
        "v": 1,
        "has_plan": True,
        "has_inline_logits": True,
        "direct": [["payer_a", [10, 20, 50]], ["payer_b", [20, 30]]],
        "fallback": [["payer_c", [40]]],
    }
    assert geo_delta.changed_loo_network_ids(pred_by_field, curr_multi_by_field) == (20, 50)
    curr_single_by_field = {
        "v": 1,
        "has_plan": True,
        "has_inline_logits": True,
        "direct": [["payer_a", [10, 20]], ["payer_b", [20, 30]]],
        "fallback": [["payer_c", [40, 60]]],
    }
    assert geo_delta.changed_loo_network_ids(pred_by_field, curr_single_by_field) == (60,)
