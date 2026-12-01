# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""The factored SQL fallback preserves the pair mapper's classifications and bounds each write."""

from types import SimpleNamespace
from uuid import UUID

import asyncpg
import pytest

from process import network_fhir_typed_hyperedge as hyperedge
from process import network_fhir_typed_hyperedge_mapping as factored
from process import network_fhir_typed_mapping as mapping
from process.network_fhir_typed_contract import TypedFHIRGraphError
from process.network_fhir_typed_sql import PAIR_DDL
from tests.test_network_fhir_typed_mapping_perf_postgres import _test_dsn

pytestmark = pytest.mark.asyncio

_GENERATION = 'edition-"one"\\é\n'
_PROVIDER = "1234567893"
_ROLES = [(False, 'role-\t"一"'), (True, "affiliation-\\é")]


class _WriteTracker:
    """Pass through a real connection and observe actual command-tag counts per membership write."""

    def __init__(self, connection, target, fail_write=None):
        self.connection = connection
        self.target = "INSERT INTO " + target + "("
        self.fail_write = fail_write
        self.writes = []

    def __getattr__(self, name):
        return getattr(self.connection, name)

    async def execute(self, sql, *arguments):
        result = await self.connection.execute(sql, *arguments)
        if self.target in sql:
            self.writes.append(int(result.split()[-1]))
            if len(self.writes) == self.fail_write:
                raise RuntimeError("injected write failure")
        return result


async def _seed_expanded_pairs(connection, networks, locations, location_rows, roles):
    await connection.execute(f"CREATE TEMP TABLE pairs({PAIR_DDL})")
    await connection.copy_records_to_table(
        "pairs",
        records=[
            (
                net_key,
                "npi",
                _PROVIDER,
                location_rows[index][2],
                location_rows[index][3],
                location_rows[index][4],
                "OrganizationAffiliation" if affiliation else "PractitionerRole",
                role_id,
                loc_name,
                "affiliation_network_participant_location" if affiliation else "role_network_direct_location",
                net_mult * loc_mult,
            )
            for affiliation, role_id in roles
            for net_key, net_mult in networks
            for index, (loc_name, loc_mult) in enumerate(locations)
        ],
    )


async def _seed(connection, networks, locations, approvals, bound_offices, roles, *, expanded):
    """Seed temporary factored hyperedge tables, bindings, and optional flat pairs oracle."""
    for kind, ddl in hyperedge.HYPEREDGE_DDL.items():
        await connection.execute(f"CREATE TEMP TABLE {kind}({ddl})")
    stage = SimpleNamespace(names=hyperedge.HYPEREDGE_DDL, relation=lambda kind: "pg_temp." + kind)
    await connection.executemany("INSERT INTO networks VALUES($1,$2)", list(enumerate(key for key, _ in networks)))
    location_rows = [
        (index, loc_name, UUID(int=index + 1), UUID(int=index + 100), f"canon{index}|street")
        for index, (loc_name, _) in enumerate(locations)
    ]
    await connection.copy_records_to_table("locations", records=location_rows)
    for table_name, pairs in (("network_sets", networks), ("location_sets", locations)):
        await connection.execute(
            f"INSERT INTO {table_name} VALUES(0,$1,$2)", list(range(len(pairs))), [mult for _, mult in pairs]
        )
    await connection.executemany(
        "INSERT INTO roles VALUES($1,$2,$3,0,0)", [(_PROVIDER, affiliation, role_id) for affiliation, role_id in roles]
    )
    stage.document = {
        "counts": {
            "pair_rows": len(roles) * len(networks) * len(locations),
            "reference_rows": len(roles) * sum(mult for _, mult in networks) * sum(mult for _, mult in locations),
        }
    }
    table_names = await mapping.create_typed_mapping_tables(connection, lookup_companions=False)
    selected = mapping.TypedGraphMapping(stage, table_names, {})
    await connection.executemany(
        f"INSERT INTO {selected.relation('bindings')} VALUES('npi',$1,$2,$3,'npi',$1)",
        [(_PROVIDER, location_rows[index][2], f"office-{index}") for index in bound_offices],
    )
    await connection.executemany(
        f"INSERT INTO {selected.relation('offices')} VALUES($1,$2,$3,$4)",
        [(_PROVIDER, *loc_row[2:]) for loc_row in location_rows],
    )
    await connection.execute("CREATE TEMP TABLE approvals(source_key text,source_generation text,network_id integer)")
    await connection.executemany(
        "INSERT INTO approvals VALUES($1,$2,$3)",
        [(networks[index][0], _GENERATION, network) for index, network in approvals]
        + [(networks[-1][0], "other-edition", 999)],
    )
    if expanded:
        await _seed_expanded_pairs(connection, networks, locations, location_rows, roles)
    return stage, selected, mapping._PreparedBindingRows("pg_temp.approvals", len(approvals) + 1)


@pytest.mark.parametrize("duplicate,inline", [(False, False), (True, False), (False, True)])
async def test_wide_role_matches_pair_evidence_counts_and_duplicate_guard(monkeypatch, duplicate, inline):
    connection = await asyncpg.connect(_test_dsn())
    try:
        networks = [('net-"\\é', 2), ("rejected", 3), ("net-漢", 1)]
        locations = [("office-\x03漢", 2), ("unmatched", 3)]
        approvals = [(0, 101), (2, 103)] + ([(0, 102)] if duplicate else [])
        stage, selected, bindings = await _seed(connection, networks, locations, approvals, [0], _ROLES, expanded=True)
        arguments = (_GENERATION,)
        if inline:
            bindings = """approved_network_bindings AS (
                SELECT jsonb_build_object('source_key',source_key,'source_scope_json',
                    jsonb_build_object('source_generation',source_generation)) record_json,network_id
                FROM pg_temp.approvals WHERE network_id>$1::integer)"""
            arguments = (0, _GENERATION)
        monkeypatch.setattr(factored, "_MEMBERSHIP_BATCH_ROWS", 2 if duplicate else 3)
        memberships_rel = selected.relation("memberships")
        tracked = _WriteTracker(connection, memberships_rel)
        rows_sql = (
            f"SELECT * FROM {memberships_rel} ORDER BY network_id,provider_system,provider_id,location_id,evidence_id"
        )
        async with connection.transaction(isolation="repeatable_read", readonly=True):
            oracle = await mapping._map_pair_pages(connection, stage, selected, bindings, arguments)
            oracle_rows = await connection.fetch(rows_sql)
            await connection.execute("DELETE FROM " + memberships_rel)
            totals = await mapping._map_pair_rows(tracked, stage, selected, bindings, arguments)
            assert await connection.fetch(rows_sql) == oracle_rows
            assert (
                totals
                == oracle
                == {
                    "mapped_pair_rows": 6 if duplicate else 4,
                    "mapped_reference_rows": 20 if duplicate else 12,
                    "unapproved_pair_rows": 4,
                    "unapproved_reference_rows": 30,
                    "unmatched_office_pair_rows": 6 if duplicate else 4,
                    "unmatched_office_reference_rows": 30 if duplicate else 18,
                }
            )
            assert tracked.writes == ([2, 2, 2] if duplicate else [3, 1])
            if duplicate:
                with pytest.raises(TypedFHIRGraphError, match="registry_fhir_typed_mapping_counts"):
                    await mapping._require_mapping_counts(connection, stage, selected, totals)
            else:
                counts = await mapping._require_mapping_counts(connection, stage, selected, totals)
                assert tuple(counts) == (1, 1)
    finally:
        await connection.close()


@pytest.mark.parametrize("approved", [False, True])
async def test_large_rejected_product_requires_no_pair_writes(approved):
    connection = await asyncpg.connect(_test_dsn())
    try:
        networks = [(f"network-{i}", 2) for i in range(650)]
        locations = [(f"location-{i}", 3) for i in range(500)]
        approvals = [(i, i + 1) for i in range(len(networks))] if approved else []
        stage, selected, bindings = await _seed(
            connection, networks, locations, approvals, [], _ROLES[:1], expanded=False
        )
        tracked = _WriteTracker(connection, selected.relation("memberships"))
        async with connection.transaction(isolation="repeatable_read", readonly=True):
            totals = await mapping._map_pair_rows(tracked, stage, selected, bindings, (_GENERATION,))
            assert not tracked.writes
            expected = dict.fromkeys(factored._PAIR_COUNTERS, 0)
            category = "unmatched_office" if approved else "unapproved"
            expected[category + "_pair_rows"] = 325_000
            expected[category + "_reference_rows"] = 1_950_000
            assert totals == expected
            await mapping._require_mapping_counts(connection, stage, selected, totals)
    finally:
        await connection.close()


async def test_partial_write_rolls_back_then_retries_across_role_pages(monkeypatch):
    connection = await asyncpg.connect(_test_dsn())
    try:
        networks = [(f"n{i}", 1) for i in range(4)]
        locations = [(f"l{i}", 1) for i in range(5)]
        stage, selected, bindings = await _seed(
            connection, networks, locations, [(i, i + 1) for i in range(4)], range(5), _ROLES, expanded=False
        )
        monkeypatch.setattr(factored, "_SQL_ROLE_PAGE_SIZE", 1)
        monkeypatch.setattr(factored, "_MEMBERSHIP_BATCH_ROWS", 7)
        target = selected.relation("memberships")
        tracked = _WriteTracker(connection, target, fail_write=2)
        async with connection.transaction(isolation="repeatable_read", readonly=True):
            with pytest.raises(RuntimeError, match="injected write failure"):
                await mapping._map_pair_rows(tracked, stage, selected, bindings, (_GENERATION,))
            assert tracked.writes == [7, 7]
            assert await connection.fetchval("SELECT count(*) FROM " + target) == 0
            tracked.writes.clear()
            tracked.fail_write = None
            totals = await mapping._map_pair_rows(tracked, stage, selected, bindings, (_GENERATION,))
            assert tracked.writes == [7, 7, 6, 7, 7, 6]
            assert totals["mapped_pair_rows"] == totals["mapped_reference_rows"] == 40
            assert await connection.fetchval("SELECT count(DISTINCT evidence_id) FROM " + target) == 40
            await mapping._require_mapping_counts(connection, stage, selected, totals)
    finally:
        await connection.close()
