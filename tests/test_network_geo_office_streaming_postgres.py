# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL oracle parity, edge-case, EXPLAIN, and lock-release tests for streaming office_map planning."""

from __future__ import annotations

import json
import os
from uuid import UUID, uuid4

import asyncpg
import pytest

from process import geo_search_office_key as gok
from process import network_geo_search_office as ngs_office
from process.network_compact_layout import CompactAddressRelation, CompactEdgeArtifact, CompactNetworkLayout
from process.network_phase_transactions import phased_transaction

_PROBE_COLUMNS = (
    "premise_key",
    "inferred_npi",
    "confidence_score",
    *(col for col, _ in ngs_office._OPTIONAL_TEXT_COLUMNS),
)


def _test_dsn() -> str:
    dsn = os.environ.get("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN is not configured")
    assert dsn is not None
    return dsn.replace("postgresql+asyncpg://", "postgresql://", 1)


def _uuid(seed: int) -> str:
    return str(UUID(int=0x20000000000000000000000000000000 + seed))


def _zero_uuid() -> str:
    return "00000000-0000-0000-0000-000000000000"


class _CountingConnection(asyncpg.Connection):
    """asyncpg Connection subclass recording SQL queries executed during office planning."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.executed_queries: list[str] = []

    async def execute(self, query: str, *args, timeout: float | None = None) -> str:
        self.executed_queries.append(query)
        return await super().execute(query, *args, timeout=timeout)

    async def fetchrow(self, query: str, *args, timeout: float | None = None, record_class=None):
        self.executed_queries.append(query)
        return await super().fetchrow(query, *args, timeout=timeout, record_class=record_class)


class _InstrumentedPlannerFactory:
    """Wrap native OfficeKeyCopyPlanner to verify binary COPY feed, fallback drain, and finish calls."""

    def __init__(self, native_cls):
        self._native_cls = native_cls
        self.feed_calls = 0
        self.drain_fallback_calls = 0
        self.finish_calls = 0

    def __call__(self, mode: str, min_score: int):
        factory = self
        inner = self._native_cls(mode, min_score)

        class _Wrapped:
            def feed_copy_bytes(self, chunk: bytes) -> None:
                factory.feed_calls += 1
                inner.feed_copy_bytes(chunk)

            def pending_fallback_count(self) -> int:
                return inner.pending_fallback_count()

            def drain_fallback(self, fn):
                factory.drain_fallback_calls += 1
                return inner.drain_fallback(fn)

            def take_output_bytes(self) -> bytes:
                return inner.take_output_bytes()

            def finish(self, fn=None):
                factory.finish_calls += 1
                return inner.finish(fn)

        return _Wrapped()


async def _create_office_fixture_tables(conn: asyncpg.Connection, schema: str) -> tuple[str, str, str, str]:
    base_rel = f"{schema}.base_addresses"
    custom_rel = f"{schema}.custom_addresses"
    staged_rel = f"{schema}.network_geo_search_staged"
    loo_rel = f"{schema}.network_geo_search_loo_scores"
    await conn.execute(
        f"""CREATE UNLOGGED TABLE {base_rel} (
            location_key text PRIMARY KEY, npi bigint, inferred_npi bigint,
            premise_key uuid, address_key uuid, entity_type text DEFAULT 'npi',
            type text, address_precision text DEFAULT 'street',
            first_line text, second_line text, formatted_address text,
            confidence_score smallint, source_count integer DEFAULT 1,
            distinct_payer_count integer DEFAULT 1, distinct_fhir_payer_count integer DEFAULT 0,
            source_record_ids text[], is_pmb boolean DEFAULT false, row_origin text DEFAULT 'base'
        )"""
    )
    await conn.execute(
        f"""CREATE UNLOGGED TABLE {custom_rel} (
            location_key text PRIMARY KEY, npi bigint, inferred_npi bigint,
            premise_key uuid, address_key uuid, entity_type text DEFAULT 'npi',
            type text, address_precision text DEFAULT 'street',
            first_line text, second_line text, formatted_address text,
            confidence_score smallint, source_count integer DEFAULT 1,
            distinct_payer_count integer DEFAULT 1, distinct_fhir_payer_count integer DEFAULT 0,
            source_record_ids text[], is_pmb boolean DEFAULT false
        )"""
    )
    await conn.execute(
        f"""CREATE UNLOGGED TABLE {staged_rel} (
            location_key text NOT NULL, npi bigint, address_key uuid,
            _office_premise_key uuid, lat double precision, long double precision,
            type text, address_precision text, confidence_score smallint,
            max_network_score smallint, source_count integer, _loo_distinct_payer_count integer
        )"""
    )
    await conn.execute(
        f"""CREATE UNLOGGED TABLE {loo_rel} (
            location_key text NOT NULL, network_scores smallint[], max_network_score smallint NOT NULL
        )"""
    )
    return base_rel, custom_rel, staged_rel, loo_rel


def _make_base_row(
    lk: str,
    npi: int | None,
    pk: str | None,
    ak: str,
    lines: tuple[str, str],
    score: int,
    overrides: dict | None = None,
) -> tuple:
    """Build one synthetic base_addresses tuple with optional field overrides."""
    extra = overrides or {}
    first_line, second_line = lines
    return (
        lk,
        npi,
        extra.get("inferred_npi"),
        pk,
        ak,
        extra.get("entity_type", "npi"),
        extra.get("row_type", "primary"),
        extra.get("precision", "street"),
        first_line,
        second_line,
        f"{first_line} {second_line}".strip(),
        score,
        extra.get("source_count", 2),
        extra.get("payer_count", 1),
        extra.get("fhir_count", 0),
        extra.get("srids"),
        False,
        "base",
    )


def _srid_and_conflict_base_rows(key_map: dict[str, str]) -> list[tuple]:
    """Return base rows exercising SRID dedupe, out-of-projection conflicts, and non-ASCII fallback."""
    return [
        _make_base_row(
            "lk-1-bare-a",
            1001,
            key_map["pk1"],
            key_map["pk1"],
            ("100 Main St", ""),
            90,
            {"row_type": "practice", "source_count": 3, "payer_count": 2, "fhir_count": 1, "srids": ["f:1", "f:1"]},
        ),
        _make_base_row(
            "lk-1-bare-low",
            1001,
            key_map["pk1"],
            key_map["pk1"],
            ("100 Main St", ""),
            30,
            {"row_type": "practice", "source_count": 1, "srids": ["ignored"]},
        ),
        _make_base_row(
            "lk-1-ste",
            1001,
            key_map["pk1"],
            key_map["ak1_ste"],
            ("100 Main St", "Suite 100"),
            90,
            {"source_count": 4, "payer_count": 2, "fhir_count": 1, "srids": ["", ""]},
        ),
        _make_base_row("lk-2-bare", 1002, key_map["pk2"], key_map["pk2"], ("200 Oak Ave", ""), 88, {"srids": ["s1"]}),
        _make_base_row(
            "lk-2-ste", 1002, key_map["pk2"], key_map["ak2_ste"], ("200 Oak Ave", "Ste 10"), 88, {"srids": ["s2"]}
        ),
        _make_base_row(
            "lk-2-inf-conflict",
            None,
            None,
            key_map["ak2_ste"],
            ("200 Oak Ave", "Ste 10"),
            50,
            {"inferred_npi": 1002, "row_type": "practice", "source_count": 1},
        ),
        _make_base_row("lk-3-bare", 1003, key_map["pk3"], key_map["pk3"], ("300 Café Blvd", ""), 85, {"srids": ["u1"]}),
        _make_base_row(
            "lk-3-ste", 1003, key_map["pk3"], key_map["ak3_ste"], ("300 Café Blvd", "Suite 3"), 85, {"srids": ["u2"]}
        ),
    ]


def _custom_loo_and_edge_base_rows(key_map: dict[str, str]) -> list[tuple]:
    """Return base rows exercising custom overrides, LOO cutoffs, nil-UUID veto, and control-char whitespace."""
    return [
        _make_base_row("lk-4-bare", 1004, key_map["pk4"], key_map["pk4"], ("400 Pine St", ""), 86, {"srids": ["c1"]}),
        _make_base_row(
            "lk-4-ste", 1004, key_map["pk4"], key_map["ak4_ste"], ("400 Pine St", ""), 70, {"srids": ["c2"]}
        ),
        _make_base_row(
            "lk-4-shadowed-veto",
            1004,
            key_map["pk4"],
            key_map["ak2_other"],
            ("400 Pine St", "Suite 999"),
            40,
            {"row_type": "practice", "source_count": 1},
        ),
        _make_base_row("lk-5-bare", 1005, key_map["pk5"], key_map["pk5"], ("500 Elm St", ""), 90, {"srids": ["l1"]}),
        _make_base_row(
            "lk-5-ste", 1005, key_map["pk5"], key_map["ak5_ste"], ("500 Elm St", "Ste 5"), 90, {"srids": ["l2"]}
        ),
        _make_base_row("lk-8-bare", 1008, key_map["pk8"], key_map["pk8"], ("800 Cedar St", ""), 85),
        _make_base_row("lk-8-ste1", 1008, key_map["pk8"], key_map["ak8_ste"], ("800 Cedar St", "Suite 1"), 85),
        _make_base_row("lk-8-nil-amb", 1008, key_map["pk8"], _zero_uuid(), ("800 Cedar St", "Suite 2"), 30),
        _make_base_row("lk-9-bare", 1009, key_map["pk9"], key_map["pk9"], ("900 Birch St", ""), 85),
        _make_base_row(
            "lk-9-fac",
            1009,
            key_map["pk9"],
            key_map["ak9_ste"],
            ("900 Birch St", "Suite 1"),
            85,
            {"entity_type": "facility_anchor\x1c"},
        ),
        _make_base_row("lk-10-bare", 1010, key_map["pk10"], key_map["pk10"], ("1000 Maple St", ""), 85),
        _make_base_row("lk-10-ste", 1010, key_map["pk10"], key_map["ak10_ste"], ("1000 Maple St", "Suite 1"), 85),
        _make_base_row(
            "lk-10-cz",
            1010,
            key_map["pk10"],
            key_map["ak10_cz"],
            ("1000 Maple St", "Suite 2"),
            30,
            {"precision": "city_zip\x1f"},
        ),
    ]


def _custom_parity_rows(key_map: dict[str, str]) -> list[tuple]:
    """Return custom address rows covering premise inheritance and veto shadowing to mail."""
    return [
        (
            "lk-4-ste",
            1004,
            None,
            None,
            key_map["ak4_ste"],
            "npi",
            "primary",
            "street",
            "",
            "Suite 40",
            "400 Pine St Suite 40",
            86,
            3,
            2,
            1,
            ["c2", "c3"],
            False,
        ),
        (
            "lk-4-shadowed-veto",
            1004,
            None,
            key_map["pk4"],
            key_map["ak2_other"],
            "npi",
            "mail",
            "street",
            "400 Pine St",
            "Suite 999",
            "400 Pine St Suite 999",
            40,
            1,
            1,
            0,
            None,
            False,
        ),
    ]


def _staged_parity_rows(key_map: dict[str, str]) -> list[tuple]:
    """Return staged geo-search rows matching the synthetic base and custom fixture."""
    return [
        ("lk-1-bare-a", 1001, key_map["pk1"], key_map["pk1"], 41.8, -87.6, "practice", "street", 90, 90, 3, 2),
        ("lk-1-bare-low", 1001, key_map["pk1"], key_map["pk1"], 41.8, -87.6, "practice", "street", 30, 30, 1, 1),
        ("lk-1-ste", 1001, key_map["ak1_ste"], key_map["pk1"], 41.8, -87.6, "primary", "street", 90, 90, 4, 2),
        ("lk-2-bare", 1002, key_map["pk2"], key_map["pk2"], 41.8, -87.6, "primary", "street", 88, 88, 2, 1),
        ("lk-2-ste", 1002, key_map["ak2_ste"], key_map["pk2"], 41.8, -87.6, "primary", "street", 88, 88, 2, 1),
        ("lk-3-bare", 1003, key_map["pk3"], key_map["pk3"], 41.8, -87.6, "primary", "street", 85, 85, 2, 1),
        ("lk-3-ste", 1003, key_map["ak3_ste"], key_map["pk3"], 41.8, -87.6, "primary", "street", 85, 85, 2, 1),
        ("lk-4-bare", 1004, key_map["pk4"], key_map["pk4"], 41.8, -87.6, "primary", "street", 86, 86, 2, 1),
        ("lk-4-ste", 1004, key_map["ak4_ste"], key_map["pk4"], 41.8, -87.6, "primary", "street", 86, 86, 3, 2),
        ("lk-5-bare", 1005, key_map["pk5"], key_map["pk5"], 41.8, -87.6, "primary", "street", 90, 90, 2, 1),
        ("lk-5-ste", 1005, key_map["ak5_ste"], key_map["pk5"], 41.8, -87.6, "primary", "street", 90, 90, 2, 1),
        ("lk-u-1", 1006, key_map["ak_unmapped"], None, 41.8, -87.6, "practice", "street", 20, 20, 1, 0),
        ("lk-u-2", 1006, key_map["ak_unmapped"], None, 41.8, -87.6, "practice", "street", 20, 20, 1, 0),
        ("lk-same", 1007, key_map["ak_dup_same_lk"], None, 41.8, -87.6, "practice", "street", 20, 20, 1, 0),
        ("lk-same", 1007, key_map["ak_dup_same_lk"], None, 41.8, -87.6, "practice", "street", 20, 20, 1, 0),
        ("lk-8-bare", 1008, key_map["pk8"], key_map["pk8"], 41.8, -87.6, "primary", "street", 85, 85, 2, 1),
        ("lk-8-ste1", 1008, key_map["ak8_ste"], key_map["pk8"], 41.8, -87.6, "primary", "street", 85, 85, 2, 1),
        ("lk-9-bare", 1009, key_map["pk9"], key_map["pk9"], 41.8, -87.6, "primary", "street", 85, 85, 2, 1),
        ("lk-9-fac", 1009, key_map["ak9_ste"], key_map["pk9"], 41.8, -87.6, "primary", "street", 85, 85, 2, 1),
        ("lk-10-bare", 1010, key_map["pk10"], key_map["pk10"], 41.8, -87.6, "primary", "street", 85, 85, 2, 1),
        ("lk-10-ste", 1010, key_map["ak10_ste"], key_map["pk10"], 41.8, -87.6, "primary", "street", 85, 85, 2, 1),
    ]


async def _seed_rich_parity_fixture(
    conn: asyncpg.Connection, cand_id: UUID, schema: str
) -> tuple[CompactNetworkLayout, str, str, dict[str, str]]:
    """Seed base, custom, staged, and LOO rows covering conflicts, nil UUIDs, Unicode, custom overrides, and LOO."""
    base_rel, custom_rel, staged_rel, loo_rel = await _create_office_fixture_tables(conn, schema)
    key_map = {
        "pk1": _uuid(1),
        "ak1_ste": _uuid(2),
        "pk2": _uuid(3),
        "ak2_ste": _uuid(4),
        "ak2_other": _uuid(5),
        "pk3": _uuid(6),
        "ak3_ste": _uuid(7),
        "pk4": _uuid(8),
        "ak4_ste": _uuid(9),
        "pk5": _uuid(10),
        "ak5_ste": _uuid(11),
        "ak_unmapped": _uuid(12),
        "ak_dup_same_lk": _uuid(13),
        "pk8": _uuid(14),
        "ak8_ste": _uuid(15),
        "pk9": _uuid(16),
        "ak9_ste": _uuid(17),
        "pk10": _uuid(18),
        "ak10_ste": _uuid(19),
        "ak10_cz": _uuid(20),
    }
    base_rows = [*_srid_and_conflict_base_rows(key_map), *_custom_loo_and_edge_base_rows(key_map)]
    await conn.executemany(
        f"INSERT INTO {base_rel} VALUES ($1,$2,$3,$4::uuid,$5::uuid,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)",
        base_rows,
    )
    await conn.executemany(
        f"INSERT INTO {custom_rel} VALUES ($1,$2,$3,$4::uuid,$5::uuid,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)",
        _custom_parity_rows(key_map),
    )
    await conn.executemany(
        f"INSERT INTO {staged_rel} VALUES ($1,$2,$3::uuid,$4::uuid,$5,$6,$7,$8,$9,$10,$11,$12)",
        _staged_parity_rows(key_map),
    )
    await conn.execute(f"INSERT INTO {loo_rel} VALUES ('lk-5-ste', ARRAY[30]::smallint[], 30)")
    layout = CompactNetworkLayout(
        CompactAddressRelation(schema, "network_slice_ref"),
        CompactAddressRelation(schema, "base_addresses"),
        (CompactEdgeArtifact(str(cand_id), schema),),
        custom=CompactAddressRelation(schema, "custom_addresses"),
    )
    return layout, staged_rel, loo_rel, key_map


async def _fetch_office_map_rows(conn: asyncpg.Connection, office_map: str) -> list[tuple]:
    rows = await conn.fetch(
        f"SELECT npi, address_key::text, office_key::text, office_location_keys "
        f"FROM {office_map} ORDER BY npi, address_key"
    )
    return [
        (int(row["npi"]), str(row["address_key"]), str(row["office_key"]), list(row["office_location_keys"]))
        for row in rows
    ]


def _legacy_oracle_conflict_ctes(staged_rel: str, loo_rel: str, src_sql: str, probe_sql: str) -> str:
    """Build legacy two-scan visible, site_src, conflict, and eligible CTEs for oracle comparison."""
    return f"""visible AS (
        SELECT g.location_key, g.npi, g._office_premise_key AS premise_key, g.address_key,
               COALESCE(lo.max_network_score, g.max_network_score)::smallint AS effective_score,
               g.source_count, g._loo_distinct_payer_count AS staged_distinct_payer_count
          FROM ONLY {staged_rel} AS g
          LEFT JOIN {loo_rel} AS lo ON lo.location_key = g.location_key
         WHERE g.npi IS NOT NULL AND g.address_key IS NOT NULL AND g._office_premise_key IS NOT NULL
           AND g.lat IS NOT NULL AND g.long IS NOT NULL
           AND g.type IN ('primary','secondary','practice','site')
           AND (g.address_precision IS NULL OR LOWER(BTRIM(g.address_precision)) = 'street')
           AND COALESCE(lo.max_network_score, g.max_network_score) >= 45
    ),
    candidate_sites AS (
        SELECT npi, premise_key FROM visible GROUP BY npi, premise_key
        HAVING min(address_key::text COLLATE "C") <> max(address_key::text COLLATE "C")
    ),
    site_src AS ({src_sql}),
    candidate_aks AS (
        SELECT DISTINCT npi, address_key FROM site_src
        UNION SELECT DISTINCT npi, address_key FROM visible
    ),
    conflicts AS (
        SELECT npi, address_key FROM (
            SELECT g.npi, g.address_key, g._office_premise_key AS premise_key FROM ONLY {staged_rel} AS g
             JOIN candidate_aks AS ca ON ca.npi = g.npi AND ca.address_key = g.address_key
            UNION ALL {probe_sql}
        ) AS all_p
         GROUP BY npi, address_key
        HAVING bool_or(premise_key IS NULL)
            OR min(premise_key::text COLLATE "C") <> max(premise_key::text COLLATE "C")
    ),
    eligible AS (
        SELECT v.* FROM visible AS v
         WHERE NOT EXISTS (SELECT 1 FROM conflicts AS ck WHERE ck.npi = v.npi AND ck.address_key = v.address_key)
    )"""


def _legacy_oracle_candidate_sql(staged_rel: str, loo_rel: str, src_sql: str, probe_sql: str) -> str:
    """Build legacy two-scan candidate projection SQL used as independent oracle."""
    prefix_ctes = _legacy_oracle_conflict_ctes(staged_rel, loo_rel, src_sql, probe_sql)
    return f"""WITH {prefix_ctes},
    cand_sites AS (
        SELECT npi, premise_key FROM eligible GROUP BY npi, premise_key
        HAVING min(address_key::text COLLATE "C") <> max(address_key::text COLLATE "C")
    ),
    ak_srids AS (
        SELECT s.npi, s.premise_key, s.address_key, COUNT(DISTINCT u.srid)::integer AS ak_srid_count
          FROM site_src AS s JOIN eligible AS ev ON ev.location_key = s.location_key
         CROSS JOIN LATERAL unnest(COALESCE(s.source_record_ids, ARRAY[]::text[])) AS u(srid)
         WHERE NOT s.is_inferred_npi AND u.srid <> '' GROUP BY s.npi, s.premise_key, s.address_key
    )
    SELECT s.npi, s.premise_key::text AS premise_key, s.address_key::text AS address_key,
           s.location_key, s.entity_type, s.type, s.address_precision, s.first_line, s.second_line,
           s.formatted_address, s.confidence_score::smallint, v.effective_score::smallint,
           COALESCE(v.source_count, s.source_count, 0)::integer AS source_count,
           COALESCE(v.staged_distinct_payer_count, s.distinct_payer_count, 0)::integer AS distinct_payer_count,
           s.distinct_fhir_payer_count, s.srid_count,
           COALESCE(a.ak_srid_count, s.srid_count, 0)::integer AS ak_srid_count,
           s.is_pmb, s.is_inferred_npi, (ck.npi IS NOT NULL) AS has_conflicting_premise,
           (v.location_key IS NOT NULL AND NOT s.is_inferred_npi) AS is_visible_eligible
      FROM site_src AS s
      JOIN cand_sites AS cs ON cs.npi = s.npi AND cs.premise_key = s.premise_key
      LEFT JOIN ak_srids AS a ON a.npi=s.npi AND a.premise_key=s.premise_key AND a.address_key=s.address_key
      LEFT JOIN conflicts AS ck ON ck.npi = s.npi AND ck.address_key = s.address_key
      LEFT JOIN eligible AS v ON v.location_key = s.location_key
     ORDER BY s.npi, s.premise_key, s.address_key, s.location_key"""


async def _run_reference_oracle(
    conn: asyncpg.Connection,
    schema: str,
    staged_rel: str,
    loo_rel: str,
    layout: CompactNetworkLayout,
) -> list[tuple]:
    """Run independent legacy two-scan SQL + pure Python reference planner on the fixture."""
    base_cols = await ngs_office._relation_columns(conn, f"{schema}.base_addresses", _PROBE_COLUMNS)
    custom_cols = await ngs_office._relation_columns(conn, f"{schema}.custom_addresses", _PROBE_COLUMNS)
    src_sql = ngs_office._effective_address_source_sql(layout, base_cols, custom_cols)
    probe_sql = ngs_office._effective_conflict_probe_sql(layout, base_cols, custom_cols)
    oracle_rows = await conn.fetch(_legacy_oracle_candidate_sql(staged_rel, loo_rel, src_sql, probe_sql))
    vis_by_site, amb_by_site = gok.group_rows_by_site(oracle_rows)
    planned = gok.plan_geo_office_keys(vis_by_site, amb_by_site)
    oracle_table = f"{schema}.oracle_office_map"
    await conn.execute(f"DROP TABLE IF EXISTS {oracle_table}")
    await conn.execute(gok.create_office_map_table_sql(oracle_table))
    await gok.write_office_map_records(conn, schema, "oracle_office_map", planned.records)
    await conn.execute(f"CREATE UNIQUE INDEX ON {oracle_table} (npi, address_key)")
    await conn.execute(
        f"""INSERT INTO {oracle_table} (npi, address_key, office_key, office_location_keys)
        SELECT g.npi, g.address_key, g.address_key, NULL::text[]
          FROM ONLY {staged_rel} AS g WHERE g.npi IS NOT NULL AND g.address_key IS NOT NULL
         GROUP BY g.npi, g.address_key HAVING count(DISTINCT g.location_key) >= 2
        ON CONFLICT (npi, address_key) DO NOTHING"""
    )
    await conn.execute(
        f"""UPDATE {oracle_table} AS om SET office_location_keys = exp.all_lks FROM (
            SELECT om2.npi, om2.office_key,
                   array_agg(DISTINCT g.location_key::text ORDER BY g.location_key::text) AS all_lks
              FROM ONLY {staged_rel} AS g
              JOIN {oracle_table} AS om2 ON om2.npi = g.npi AND om2.address_key = g.address_key
             GROUP BY om2.npi, om2.office_key
        ) AS exp WHERE om.npi = exp.npi AND om.office_key = exp.office_key"""
    )
    return await _fetch_office_map_rows(conn, oracle_table)


def _assert_expected_office_map(rows: list[tuple], key_map: dict[str, str]) -> None:
    by_npi: dict[int, list[tuple]] = {}
    for npi_val, ak, ok, lks in rows:
        by_npi.setdefault(npi_val, []).append((ak, ok, lks))
    assert set(by_npi) == {1001, 1003, 1004, 1006, 1010}
    assert all(ok == key_map["ak1_ste"] for _, ok, _ in by_npi[1001])
    assert by_npi[1001][0][2] == ["lk-1-bare-a", "lk-1-bare-low", "lk-1-ste"]
    assert all(ok == key_map["ak3_ste"] for _, ok, _ in by_npi[1003])
    assert all(ok == key_map["ak4_ste"] for _, ok, _ in by_npi[1004])
    assert all(ok == key_map["ak10_ste"] for _, ok, _ in by_npi[1010])
    assert by_npi[1006] == [(key_map["ak_unmapped"], key_map["ak_unmapped"], ["lk-u-1", "lk-u-2"])]
    assert {1002, 1005, 1007, 1008, 1009}.isdisjoint(by_npi)


@pytest.mark.asyncio
async def test_streaming_office_native_binary_copy_and_oracle_parity(monkeypatch):
    """Verify Rust binary COPY streaming (including disk spool) matches legacy two-scan oracle bit-for-bit."""
    native_cls = gok._resolve_native_office_copy_planner()
    if native_cls is None:
        pytest.skip("Native OfficeKeyCopyPlanner extension is not built in this environment")
    conn = await asyncpg.connect(_test_dsn())
    cand_id = uuid4()
    schema = f"network_candidate_{cand_id.hex}"
    planner_factory = _InstrumentedPlannerFactory(native_cls)
    try:
        await conn.execute(f"CREATE SCHEMA {schema}")
        layout, staged_rel, loo_rel, key_map = await _seed_rich_parity_fixture(conn, cand_id, schema)

        async def _run_build(*, has_carried_loo: bool = True, has_staged_premise_key: bool = True) -> list[tuple]:
            async with phased_transaction(conn):
                office_map = await ngs_office.build_network_geo_office_map(
                    conn,
                    schema,
                    staged_rel,
                    layout,
                    loo_scores_table=loo_rel,
                    loo_plan=None,
                    has_carried_loo=has_carried_loo,
                    has_staged_premise_key=has_staged_premise_key,
                )
                return await _fetch_office_map_rows(conn, office_map)

        monkeypatch.setattr(gok, "_resolve_native_office_copy_planner", lambda: planner_factory)
        monkeypatch.setattr(gok, "_OFFICE_COPY_SPOOL_BYTES", 1)
        monkeypatch.setattr(gok, "_FALLBACK_DRAIN_THRESHOLD", 1)
        native_rows = await _run_build()
        assert planner_factory.feed_calls > 0 and planner_factory.finish_calls == 1

        from api import npi_address_site_collapse_native as collapse_native

        monkeypatch.setattr(collapse_native, "DEFAULT_SITE_COLLAPSE_BACKEND", "rust")
        native_rust_rows = await _run_build()
        monkeypatch.setattr(collapse_native, "DEFAULT_SITE_COLLAPSE_BACKEND", "python")
        python_mode_rows = await _run_build()
        assert planner_factory.drain_fallback_calls > 0
        oracle_rows = await _run_reference_oracle(conn, schema, staged_rel, loo_rel, layout)

        monkeypatch.setattr(collapse_native, "DEFAULT_SITE_COLLAPSE_BACKEND", "auto")
        monkeypatch.setattr(gok, "_resolve_native_office_copy_planner", lambda: None)
        fallback_rows = await _run_build()

        assert native_rows == native_rust_rows == python_mode_rows == fallback_rows == oracle_rows
        _assert_expected_office_map(native_rows, key_map)

        no_premise_rows = await _run_build(has_staged_premise_key=False)
        assert no_premise_rows == [
            (1001, key_map["pk1"], key_map["pk1"], ["lk-1-bare-a", "lk-1-bare-low"]),
            (1006, key_map["ak_unmapped"], key_map["ak_unmapped"], ["lk-u-1", "lk-u-2"]),
        ]
        await conn.execute(f"ALTER TABLE {staged_rel} DROP COLUMN _loo_distinct_payer_count")
        no_carried_rows = await _run_build(has_carried_loo=False)
        assert {mapped_entry[0] for mapped_entry in no_carried_rows} == {1001, 1003, 1004, 1006, 1010}
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await conn.close()


def _collect_plan_nodes(plan_node: dict) -> list[tuple[str, str | None]]:
    nodes = [(str(plan_node.get("Node Type", "")), plan_node.get("Relation Name"))]
    for child in plan_node.get("Plans", ()):
        nodes.extend(_collect_plan_nodes(child))
    return nodes


async def _verify_custom_base_index_scan(
    conn: asyncpg.Connection,
    schema: str,
    layout: CompactNetworkLayout,
) -> None:
    base_rel = f"{schema}.base_addresses"
    await conn.execute(
        f"INSERT INTO {base_rel} (location_key, npi, premise_key, address_key, type, first_line) "
        f"SELECT 'lk-pad-' || idx, 900000 + idx, '{_uuid(99)}'::uuid, '{_uuid(99)}'::uuid, 'primary', 'Pad St' "
        "FROM generate_series(1, 500) AS series(idx)"
    )
    await conn.execute(f"ANALYZE {base_rel}")
    await conn.execute(f"ANALYZE {schema}.custom_addresses")
    base_cols = await ngs_office._relation_columns(conn, base_rel, _PROBE_COLUMNS)
    custom_cols = await ngs_office._relation_columns(conn, f"{schema}.custom_addresses", _PROBE_COLUMNS)
    await conn.execute(f"CREATE UNLOGGED TABLE {schema}._t_npis (npi bigint)")
    await conn.execute(f"CREATE UNLOGGED TABLE {schema}._t_sites (npi bigint, premise_key uuid)")
    await conn.execute(f"CREATE UNLOGGED TABLE {schema}._t_vis (npi bigint, address_key uuid, premise_key uuid)")
    await conn.execute(f"CREATE UNLOGGED TABLE {schema}._t_vor (location_key text, is_multi_vis_ak boolean)")
    custom_sql = ngs_office.custom_resolved_extract_sql(
        layout,
        base_cols,
        custom_cols,
        raw_npis_rel=f"{schema}._t_npis",
        raw_sites_rel=f"{schema}._t_sites",
        vis_aks_rel=f"{schema}._t_vis",
        visible_on_raw_rel=f"{schema}._t_vor",
    )
    async with conn.transaction():
        await conn.execute("SET LOCAL enable_nestloop = on")
        plan_json = json.loads(await conn.fetchval(f"EXPLAIN (FORMAT JSON) {custom_sql}"))
    base_nodes = [ntype for ntype, rel in _collect_plan_nodes(plan_json[0]["Plan"]) if rel == "base_addresses"]
    assert base_nodes and all("Index" in ntype for ntype in base_nodes)


@pytest.mark.asyncio
async def test_streaming_office_base_scan_and_lock_release(monkeypatch):
    """Verify single base-table scan, PK lookup for custom rows, and AccessShareLock release before planning."""
    conn = await asyncpg.connect(_test_dsn(), connection_class=_CountingConnection)
    probe = await asyncpg.connect(_test_dsn())
    cand_id = uuid4()
    schema = f"network_candidate_{cand_id.hex}"
    acquired_locks: list[str] = []
    try:
        await conn.execute(f"CREATE SCHEMA {schema}")
        layout, staged_rel, loo_rel, _key_map = await _seed_rich_parity_fixture(conn, cand_id, schema)
        base_rel = f"{schema}.base_addresses"
        await _verify_custom_base_index_scan(conn, schema, layout)

        await conn.execute(f"TRUNCATE TABLE {schema}.custom_addresses")
        conn.executed_queries.clear()
        real_stream_plan = ngs_office.stream_plan_office_map_from_candidates

        async def _probing_stream_plan(*args, **kwargs):
            async with probe.transaction():
                await probe.execute(f"LOCK TABLE {base_rel} IN ACCESS EXCLUSIVE MODE NOWAIT")
                acquired_locks.append(base_rel)
            return await real_stream_plan(*args, **kwargs)

        monkeypatch.setattr(ngs_office, "stream_plan_office_map_from_candidates", _probing_stream_plan)
        async with phased_transaction(conn):
            office_map = await ngs_office.build_network_geo_office_map(
                conn,
                schema,
                staged_rel,
                layout,
                loo_scores_table=loo_rel,
                loo_plan=None,
                has_carried_loo=True,
                has_staged_premise_key=True,
            )
            assert await conn.fetchval(f"SELECT count(*) FROM {office_map}") > 0
        base_extracts = [
            query
            for query in conn.executed_queries
            if "base_addresses" in query and "network_geo_search_office_site_rows" in query
        ]
        assert len(base_extracts) == 1
        assert acquired_locks == [base_rel]
    finally:
        await probe.close()
        await conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await conn.close()


def _office_worker_pool_factory(dsn: str):
    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def _factory(*, max_workers: int = 2):
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=max(1, max_workers))
        try:
            yield pool
        finally:
            await pool.close()

    return _factory


async def _pad_base_addresses_for_multipage_waves(conn: asyncpg.Connection, schema: str, pad_rows: int = 400) -> None:
    """Pad base_addresses across multiple heap pages so parallel CTID waves span several shards."""
    base_rel = f"{schema}.base_addresses"
    pad_text = "P" * 240
    await conn.execute(
        f"""INSERT INTO {base_rel} (
            location_key, npi, premise_key, address_key, entity_type, type, address_precision,
            first_line, second_line, formatted_address, confidence_score, row_origin
        )
        SELECT 'lk-pad-' || idx, 9000000 + idx, '{_uuid(90)}'::uuid, '{_uuid(91)}'::uuid,
               'npi', 'practice', 'street', $1, '', $1, 80, 'base'
          FROM generate_series(1, $2) AS series(idx)""",
        pad_text,
        pad_rows,
    )
    await conn.execute(f"ANALYZE {base_rel}")


async def _seed_dual_classification_and_padding(conn: asyncpg.Connection, schema: str, key_map: dict[str, str]) -> None:
    """Seed a true dual-classification row, duplicate cross-shard witnesses, and multi-page padding."""
    pk_other = _uuid(77)
    ak_other_a = _uuid(78)
    ak_other_b = _uuid(79)
    await conn.executemany(
        f"INSERT INTO {schema}.base_addresses VALUES "
        "($1,$2,$3,$4::uuid,$5::uuid,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)",
        [
            _make_base_row("lk-1-oa", 1001, pk_other, ak_other_a, ("700 Lake Rd", ""), 85, {"srids": ["o1"]}),
            _make_base_row("lk-1-ob", 1001, pk_other, ak_other_b, ("700 Lake Rd", "Ste 7"), 85, {"srids": ["o2"]}),
            _make_base_row(
                "lk-1-dual",
                1001,
                pk_other,
                key_map["ak1_ste"],
                ("700 Lake Rd", "Suite 100"),
                80,
                {"row_type": "practice"},
            ),
        ],
    )
    await conn.executemany(
        f"INSERT INTO {schema}.network_geo_search_staged VALUES ($1,$2,$3::uuid,$4::uuid,$5,$6,$7,$8,$9,$10,$11,$12)",
        [
            ("lk-1-oa", 1001, ak_other_a, pk_other, 41.8, -87.6, "primary", "street", 85, 85, 2, 1),
            ("lk-1-ob", 1001, ak_other_b, pk_other, 41.8, -87.6, "primary", "street", 85, 85, 2, 1),
        ],
    )
    await _pad_base_addresses_for_multipage_waves(conn, schema, pad_rows=1800)
    await conn.execute(
        f"INSERT INTO {schema}.base_addresses VALUES "
        "($1,$2,$3,$4::uuid,$5::uuid,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)",
        *(
            _make_base_row(
                "lk-2-dup-witness",
                1002,
                None,
                key_map["ak2_ste"],
                ("200 Oak Ave", "Ste 10"),
                50,
                {"row_type": "practice"},
            )
        ),
    )
    await conn.execute(f"ANALYZE {schema}.base_addresses")


async def _run_phased_office_build(
    conn: asyncpg.Connection,
    dsn: str,
    schema: str,
    staged_rel: str,
    layout: CompactNetworkLayout,
    loo_rel: str,
    *,
    is_held: bool = False,
) -> list[tuple]:
    from contextlib import nullcontext

    from process.network_phase_transactions import held_phase, network_worker_pool_factory

    async with phased_transaction(conn):
        hold_ctx = held_phase(conn) if is_held else nullcontext()
        with hold_ctx, network_worker_pool_factory(_office_worker_pool_factory(dsn)):
            office_map = await ngs_office.build_network_geo_office_map(
                conn,
                schema,
                staged_rel,
                layout,
                loo_scores_table=loo_rel,
                loo_plan=None,
                has_carried_loo=True,
                has_staged_premise_key=True,
            )
        return await _fetch_office_map_rows(conn, office_map)


def _make_wave_config(pages: int, *, wave_shards: int, divisor: int):
    from process import network_ctid_waves as ctid_waves

    return ctid_waves.CtidWaveConfig(
        worker_count=2,
        wave_shards=wave_shards,
        min_pages=2,
        work_mem="64MB",
        extra_worker_settings=(("enable_nestloop", "off"),),
        target_blocks_per_shard=max(1, pages // divisor),
    )


def _make_two_stage_rotation_repins(dsn: str, schema: str, rotations: list[str], custom_repin_inputs: list[str]):
    active_table_names = ["base_addresses"]

    async def _rotating_repin(_connection, _relation):
        ext = await asyncpg.connect(dsn)
        try:
            site_tbl = f"{schema}.{ngs_office._OFFICE_SITE_ROWS_TABLE}"
            site_exists = await ext.fetchval("SELECT to_regclass($1) IS NOT NULL", site_tbl)
            committed = int(await ext.fetchval(f"SELECT count(*) FROM {site_tbl}") or 0) if site_exists else 0
            if active_table_names[0] == "base_addresses" and committed > 0:
                await ext.execute(f"ALTER TABLE {schema}.base_addresses RENAME TO base_addresses_rot1")
                await ext.execute(f"CREATE UNLOGGED TABLE {schema}.base_addresses (LIKE {schema}.base_addresses_rot1)")
                active_table_names[0] = "base_addresses_rot1"
                rotations.append("mid_wave")
        finally:
            await ext.close()
        return CompactAddressRelation(schema, active_table_names[0])

    async def _custom_repin(_connection, relation):
        if active_table_names[0] == "base_addresses_rot1":
            custom_repin_inputs.append(relation.table_name)
            ext = await asyncpg.connect(dsn)
            try:
                await ext.execute(f"ALTER TABLE {schema}.base_addresses_rot1 RENAME TO base_addresses_rot2")
                await ext.execute(
                    f"CREATE UNLOGGED TABLE {schema}.base_addresses_rot1 (LIKE {schema}.base_addresses_rot2)"
                )
                active_table_names[0] = "base_addresses_rot2"
                rotations.append("pre_custom")
            finally:
                await ext.close()
        return CompactAddressRelation(schema, active_table_names[0])

    return _rotating_repin, _custom_repin


@pytest.mark.asyncio
async def test_parallel_office_extract_matches_serial_and_oracle_with_dual_classification(monkeypatch):
    """Parallel CTID-wave extraction matches serial and legacy oracle bit-for-bit across dual-class and custom rows."""
    from process import network_ctid_waves as ctid_waves
    from process import network_geo_search_office_parallel as office_par

    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    cand_id = uuid4()
    schema = f"network_candidate_{cand_id.hex}"
    try:
        await conn.execute(f"CREATE SCHEMA {schema}")
        layout, staged_rel, loo_rel, key_map = await _seed_rich_parity_fixture(conn, cand_id, schema)
        await _seed_dual_classification_and_padding(conn, schema, key_map)
        pages = await ctid_waves.heap_page_count(conn, f"{schema}.base_addresses")
        assert pages >= 32
        monkeypatch.setattr(
            office_par, "OFFICE_EXTRACT_WAVE_CONFIG", _make_wave_config(pages, wave_shards=4, divisor=8)
        )

        observed_events: list[dict] = []
        orig_log = office_par.log_substep_elapsed

        def _capture_log(label, elapsed_s, *, outcome="ok", metrics=None):
            if label == "office_source_extract":
                observed_events.append({"outcome": outcome, **(metrics or {})})
            orig_log(label, elapsed_s, outcome=outcome, metrics=metrics)

        monkeypatch.setattr(office_par, "log_substep_elapsed", _capture_log)
        par_rows = await _run_phased_office_build(conn, dsn, schema, staged_rel, layout, loo_rel)
        assert observed_events and observed_events[-1]["parallel"] == 1 and observed_events[-1]["shards"] >= 8

        ser_rows = await _run_phased_office_build(conn, dsn, schema, staged_rel, layout, loo_rel, is_held=True)
        assert observed_events[-1]["parallel"] == 0
        assert par_rows == ser_rows == await _run_reference_oracle(conn, schema, staged_rel, loo_rel, layout)

        no_custom_layout = CompactNetworkLayout(layout.ref_map, layout.base, layout.artifacts, custom=None)
        nc_rows = await _run_phased_office_build(conn, dsn, schema, staged_rel, no_custom_layout, loo_rel)
        assert nc_rows and nc_rows != par_rows
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await conn.close()


@pytest.mark.asyncio
async def test_parallel_office_extract_follows_mid_wave_and_post_wave_rotation(monkeypatch):
    """Parallel office extraction follows address-heap cutover both mid-wave and immediately before custom pass."""
    from process import network_ctid_waves as ctid_waves
    from process import network_geo_search_office_parallel as office_par

    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    cand_id = uuid4()
    schema = f"network_candidate_{cand_id.hex}"
    try:
        await conn.execute(f"CREATE SCHEMA {schema}")
        layout, staged_rel, loo_rel, key_map = await _seed_rich_parity_fixture(conn, cand_id, schema)
        await _seed_dual_classification_and_padding(conn, schema, key_map)
        oracle_rows = await _run_reference_oracle(conn, schema, staged_rel, loo_rel, layout)
        pages = await ctid_waves.heap_page_count(conn, f"{schema}.base_addresses")
        assert pages >= 32
        monkeypatch.setattr(
            office_par, "OFFICE_EXTRACT_WAVE_CONFIG", _make_wave_config(pages, wave_shards=2, divisor=8)
        )

        rotations: list[str] = []
        custom_repin_inputs: list[str] = []
        mid_repin, custom_repin = _make_two_stage_rotation_repins(dsn, schema, rotations, custom_repin_inputs)
        monkeypatch.setattr(ctid_waves, "phase_address_heap", mid_repin)
        monkeypatch.setattr(office_par, "phase_address_heap", custom_repin)

        actual_rows = await _run_phased_office_build(conn, dsn, schema, staged_rel, layout, loo_rel)
        assert rotations == ["mid_wave", "pre_custom"]
        assert custom_repin_inputs == ["base_addresses_rot1"]
        assert actual_rows == oracle_rows
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await conn.close()


@pytest.mark.asyncio
async def test_parallel_office_extract_mismatch_cleans_up_and_resumes_cleanly(monkeypatch):
    """Count mismatch fails without falling back to serial, cleans up all office stages, and resumes cleanly."""
    from process import network_ctid_waves as ctid_waves
    from process import network_geo_search_office_parallel as office_par

    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    cand_id = uuid4()
    schema = f"network_candidate_{cand_id.hex}"
    try:
        await conn.execute(f"CREATE SCHEMA {schema}")
        layout, staged_rel, loo_rel, key_map = await _seed_rich_parity_fixture(conn, cand_id, schema)
        await _pad_base_addresses_for_multipage_waves(conn, schema, pad_rows=1800)
        oracle_rows = await _run_reference_oracle(conn, schema, staged_rel, loo_rel, layout)
        pages = await ctid_waves.heap_page_count(conn, f"{schema}.base_addresses")
        assert pages >= 32
        monkeypatch.setattr(
            office_par, "OFFICE_EXTRACT_WAVE_CONFIG", _make_wave_config(pages, wave_shards=4, divisor=8)
        )

        real_wave_rows = office_par.run_address_ctid_wave_rows

        async def _corrupted_shard_rows(*args, **kwargs):
            outcome, rows = await real_wave_rows(*args, **kwargs)
            corrupted_rows = [{**rows[0], "site_rows": int(rows[0]["site_rows"]) + 999}, *rows[1:]]
            return outcome, corrupted_rows

        with monkeypatch.context() as patch:
            patch.setattr(office_par, "run_address_ctid_wave_rows", _corrupted_shard_rows)
            with pytest.raises(RuntimeError, match="count mismatch"):
                await _run_phased_office_build(conn, dsn, schema, staged_rel, layout, loo_rel)

        expected_stages = {
            "network_geo_search_office_sv_dedup",
            "network_geo_search_office_conflict_witnesses",
            *ngs_office.OFFICE_STAGE_TABLES,
        }
        assert {"network_geo_search_office_sv_dedup", "network_geo_search_office_conflict_witnesses"} <= set(
            ngs_office.OFFICE_STAGE_TABLES
        )
        leftover = await conn.fetch(
            "SELECT tablename FROM pg_tables WHERE schemaname = $1 AND tablename = ANY($2::text[])",
            schema,
            sorted(expected_stages),
        )
        assert leftover == []

        resumed_rows = await _run_phased_office_build(conn, dsn, schema, staged_rel, layout, loo_rel)
        assert resumed_rows == oracle_rows
        _assert_expected_office_map(resumed_rows, key_map)
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await conn.close()
