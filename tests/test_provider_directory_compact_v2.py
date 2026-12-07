# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Pure unit tests for compact-v2 encoding, DDL, edition detection, and membership SQL rewrites."""

import json
from unittest.mock import AsyncMock

import pytest

from process import network_fhir_membership_source as membership
from process import provider_directory_compact_edition as edition
from process import provider_directory_compact_payload as compact
from process import provider_directory_compact_v2 as compact_v2
from process import provider_directory_generic_candidate as candidate
from process.network_fhir_membership_source import FHIRMembershipSourceError, PinnedFHIRMembershipSource
from tests.test_provider_directory_compact_payload import resource


def _v2_tables(*, with_index=True):
    return compact.CompactPayloadTables(
        "compact_ed",
        edition.OUTPUT_ALIASES,
        edition.REFERENCE_SETS,
        edition.BODY_BLOCKS,
        edition.SHARED_BODIES,
        edition.REFERENCE_TOKENS,
        shared_body_index="body_index" if with_index else None,
        is_v2=True,
    )


def _sample_pin(source_id="source-example"):
    return PinnedFHIRMembershipSource(
        schema_name="compact_ed",
        source_id=source_id,
        endpoint_id="endpoint-example",
        dataset_id="edition-one",
        dataset_sha256="d" * 64,
        release_id="release-one",
        resource_relation={"schema": "compact_ed", "name": "provider_directory_dataset_resource"},
        alias_scope="scope-1",
        as_of="2026-11-26",
    )


def test_compact_v2_cache_apply_and_bounds(monkeypatch):
    """Promote committed entries into CompactV2Cache while enforcing cache size caps."""
    cache = compact_v2.CompactV2Cache()
    cache.apply(None)
    cache.apply({})
    assert not cache.is_token_cache_loaded
    monkeypatch.setattr(compact_v2, "_MAX_CACHED_BODIES", 1)
    monkeypatch.setattr(compact_v2, "_MAX_CACHED_REFS", 1)
    monkeypatch.setattr(compact_v2, "_MAX_CACHED_TOKENS", 1)
    cache.apply(
        {
            "tokens_loaded": True,
            "tokens_complete": True,
            "token_id_by_ref": {"Organization/net-1": 1, "Organization/net-2": 2},
            "next_token_id": 3,
            "next_shared_block_ordinal": 5,
            "next_set_id": 9,
            "body_loc_by_hash": {b"a" * 32: (0, 0, b"1" * 16), b"b" * 32: (0, 1, b"2" * 16)},
            "ref_set_by_hash": {b"c" * 32: (1, b"3" * 16), b"d" * 32: (2, b"4" * 16)},
        }
    )
    assert cache.is_token_cache_loaded and not cache.is_token_cache_complete
    assert cache.token_id_by_ref == {"Organization/net-1": 1}
    assert (cache.next_token_id, cache.next_shared_block_ordinal, cache.next_set_id) == (3, 5, 9)
    assert len(cache.body_loc_by_hash) == 1
    assert len(cache.ref_set_by_hash) == 1


@pytest.mark.parametrize(
    ("provenance", "expected_prefix", "expected_mask", "remaining_keys"),
    [
        (
            {
                "resource_url": "https://api.example.test/fhir/Practitioner/p1",
                "fhir_self_url": "https://api.example.test/fhir/Practitioner/p1",
            },
            "https://api.example.test/fhir",
            3,
            set(),
        ),
        (
            {
                "resource_url": "https://api.example.test/fhir/Practitioner/p1",
                "fhir_self_url": "https://other.example.test/fhir/Practitioner/p1",
            },
            "https://api.example.test/fhir",
            1,
            {"fhir_self_url"},
        ),
        (
            {
                "resource_url": None,
                "fhir_self_url": "https://api.example.test/fhir/Practitioner/p1",
            },
            "https://api.example.test/fhir",
            2,
            {"resource_url"},
        ),
        (
            {
                "resource_url": "https://api.example.test/fhir/Practitioner/other",
                "fhir_self_url": 123,
            },
            None,
            0,
            {"resource_url", "fhir_self_url"},
        ),
    ],
)
def test_extract_url_prefix_elides_matching_transport_urls(provenance, expected_prefix, expected_mask, remaining_keys):
    """Elide only exact {prefix}/{resource_type}/{resource_id} transport URLs cleanly."""
    provenance_by_field = dict(provenance)
    prefix, mask = compact_v2._extract_url_prefix(provenance_by_field, "Practitioner", "p1")
    assert (prefix, mask) == (expected_prefix, expected_mask)
    assert set(provenance_by_field) == remaining_keys


def test_split_v2_row_separates_body_provenance_and_refs():
    """Extract canonical body, optional provenance, reference arrays, and URL prefix losslessly."""
    entry = resource(
        "role-1",
        healthcare_service_refs=["HealthcareService/s1"],
        network_refs=["Organization/n1"],
        resource_url="https://api.example.test/PractitionerRole/role-1",
        fhir_self_url="https://api.example.test/PractitionerRole/role-1",
    )
    split = compact_v2._split_v2_row(entry, has_float=False)
    assert len(split[0]) == 32
    assert json.loads(split[1]) == {"location_refs": ["Location/office"]}
    assert split[2] is None
    assert split[3:7] == (2, ["HealthcareService/s1"], 2, ["Organization/n1"])
    assert split[7:] == (True, "https://api.example.test", 3)


def test_text_array_block_packer_splits_by_rows_and_copy_bytes(monkeypatch):
    """Split text[] blocks at both row count and conservative COPY frame byte bounds."""
    empty_packer = compact_v2._TextArrayBlockPacker(("dataset",), 0, compact_v2.POINT_BLOCK_ROWS)
    assert empty_packer.finish() == []

    row_packer = compact_v2._TextArrayBlockPacker(("dataset",), 10, compact_v2.POINT_BLOCK_ROWS)
    slots = [row_packer.append(json.dumps({"index": index})) for index in range(35)]
    blocks = row_packer.finish()
    assert [len(block[2]) for block in blocks] == [16, 16, 3]
    assert [block[1] for block in blocks] == [10, 11, 12]
    assert slots[0] == (10, 0) and slots[16] == (11, 0) and slots[-1] == (12, 2)

    monkeypatch.setattr(candidate, "COPY_MAX_BYTES", 1500)
    byte_packer = compact_v2._TextArrayBlockPacker(("dataset",), 0, compact_v2.SEQ_BLOCK_ROWS)
    for index in range(6):
        byte_packer.append(json.dumps({"payload": ('"\\' * 90) + str(index)}))
    byte_blocks = byte_packer.finish()
    assert len(byte_blocks) > 1
    assert sum(len(block[2]) for block in byte_blocks) == 6

    sample_entries = [json.dumps({"payload": '"\\a' * 10}), json.dumps({"payload": '"\\b' * 10})]
    exact_limit = (
        candidate.copy_record_bytes((0, *compact._copy_charge(("dataset", 0, sample_entries))))
        + candidate.COPY_FRAME_BYTES
    )
    for limit, expected_blocks in ((exact_limit, 1), (exact_limit - 1, 2)):
        monkeypatch.setattr(candidate, "COPY_MAX_BYTES", limit)
        boundary_packer = compact_v2._TextArrayBlockPacker(("dataset",), 0, compact_v2.SEQ_BLOCK_ROWS)
        for entry_text in sample_entries:
            boundary_packer.append(entry_text)
        assert len(boundary_packer.finish()) == expected_blocks


def test_compact_v2_ddl_and_resource_sql_contracts():
    """Verify native PostgreSQL DDL without FKs/triggers and optional SQL clauses."""
    with_index = compact_v2.compact_v2_ddl(_v2_tables(with_index=True))
    without_index = compact_v2.compact_v2_ddl(_v2_tables(with_index=False), defer_secondary_indexes=True)
    assert any("body_index" in stmt for stmt in with_index)
    assert not any("body_index" in stmt for stmt in without_index)
    assert len(without_index) == 5
    for statement in with_index:
        upper_sql = statement.upper()
        assert "FOREIGN KEY" not in upper_sql and "TRIGGER" not in upper_sql and "FUNCTION" not in upper_sql

    full_sql = compact_v2.compact_v2_resource_sql(_v2_tables(), observations=True, alias_cte="selected")
    assert "a.batch_ordinal,a.row_ordinal" in full_sql
    assert 'FROM "selected" a' in full_sql
    assert "healthcare_service_refs" in full_sql and "network_refs" in full_sql

    trimmed_sql = compact_v2.compact_v2_resource_sql(
        _v2_tables(), include_service_refs=False, include_network_refs=False
    )
    assert "healthcare_service_refs" not in trimmed_sql and "network_refs" not in trimmed_sql


@pytest.mark.asyncio
async def test_compact_edition_tables_detection():
    """Detect flat, v1, v14, and v2 published editions while failing closed on malformed metadata."""
    connection = AsyncMock()
    connection.fetchrow.return_value = {"format_present": False, "aliases_present": False}
    assert await edition.compact_edition_tables(connection, "flat_ed") is None

    connection.fetchrow.return_value = {"format_present": False, "aliases_present": True}
    with pytest.raises(candidate.GenericCandidateError, match="format_missing"):
        await edition.compact_edition_tables(connection, "broken_ed")

    connection.fetchrow.return_value = {"format_present": True, "aliases_present": True}
    connection.fetch.return_value = [{"format_id": compact.FORMAT}]
    v1_tables = await edition.compact_edition_tables(connection, "v1_ed")
    assert not v1_tables.is_v2 and v1_tables.shared_bodies is None

    connection.fetch.return_value = [{"format_id": compact.SHARED_BODY_FORMAT}]
    connection.fetchval.return_value = True
    v14_tables = await edition.compact_edition_tables(connection, "v14_ed")
    assert not v14_tables.is_v2 and v14_tables.shared_bodies == edition.SHARED_BODIES
    assert v14_tables.reference_tokens == edition.REFERENCE_TOKENS

    connection.fetch.return_value = [{"format_id": compact.COMPACT_V2_FORMAT}]
    v2_tables = await edition.compact_edition_tables(connection, "v2_ed")
    assert v2_tables.is_v2 and v2_tables.shared_body_index is None
    assert v2_tables.reference_tokens == edition.REFERENCE_TOKENS

    connection.fetch.return_value = [{"format_id": "unknown-format"}]
    with pytest.raises(candidate.GenericCandidateError, match="format_changed"):
        await edition.compact_edition_tables(connection, "bad_ed")


def test_compact_membership_sql_rewrites_and_anchor_guards():
    """Rewrite batch and witness SQL for compact-v2, preserve CMS provider joins, and guard anchors."""
    pin = _sample_pin()
    v2_tables = _v2_tables(with_index=False)
    v14_tables = compact.CompactPayloadTables(
        "compact_ed",
        edition.OUTPUT_ALIASES,
        edition.REFERENCE_SETS,
        edition.BODY_BLOCKS,
        edition.SHARED_BODIES,
        edition.REFERENCE_TOKENS,
    )

    flat_sql = membership._extraction_sql(pin, '"reg"', False)
    assert membership._compact_membership_sql(flat_sql, pin, None, reviewed=False) == flat_sql

    reviewed_v2_sql = membership._extraction_sql(pin, '"reg"', True, compact_tables=v2_tables)
    assert "page_network_sets AS MATERIALIZED" in reviewed_v2_sql
    assert "WHERE dataset_id=$8" in reviewed_v2_sql
    assert "provider.npi_text" in reviewed_v2_sql

    v14_sql = membership._extraction_sql(pin, '"reg"', False, compact_tables=v14_tables)
    assert "page_aliases AS MATERIALIZED" in v14_sql
    assert "page_network_sets" not in v14_sql

    witness_v2_sql = membership._source_witness_sql_v2(pin, compact_tables=v2_tables)
    assert "page_network_sets AS MATERIALIZED" in witness_v2_sql
    assert 'COLLATE "C"' in witness_v2_sql

    cms_sql = membership._extraction_sql(_sample_pin("cms-npd"), '"reg"', False, compact_tables=v2_tables)
    assert f'"compact_ed"."{edition.OUTPUT_ALIASES}" provider' not in cms_sql
    assert f'"compact_ed"."{edition.OUTPUT_ALIASES}" location' in cms_sql

    with pytest.raises(FHIRMembershipSourceError, match="page SQL anchor"):
        membership._compact_membership_sql("SELECT 1", pin, v2_tables, reviewed=False)
    with pytest.raises(FHIRMembershipSourceError, match="network SQL anchor"):
        membership._rewrite_v2_network_refs_sql("SELECT 1")


def test_prepare_and_bind_v2_batch_matches_segment_preparation():
    """Pre-preparing compact-v2 rows before lock acquisition matches inline segment prep byte-for-byte."""
    sample_rows = [
        resource(
            "role-1",
            healthcare_service_refs=["HealthcareService/s1", "HealthcareService/s2"],
            network_refs=["Organization/n1"],
            resource_url="https://api.example.test/PractitionerRole/role-1",
            fhir_self_url="https://api.example.test/PractitionerRole/role-1",
            fhir_meta={"lastUpdated": "2026-12-01T00:00:00Z"},
        ),
        resource(
            "role-2",
            npi="1234567890",
            healthcare_service_refs=None,
            network_refs=["Organization/n1"],
            floats=[-0.0, 1e20],
        ),
    ]
    prepped = compact_v2.prepare_v2_batch_rows("dataset", sample_rows)
    bound = compact_v2.bind_prepared_v2_batch(prepped, 42)
    direct = compact_v2._prepare_v2_segments("dataset", ((42, 0, sample_rows),))
    assert bound == direct


def test_live_compact_v2_cache_commit_rollback_mvcc_and_reset(monkeypatch):
    """Promote only committed entries and support MVCC ordinal handoff."""
    cache_by_key = {}
    tables = _v2_tables(with_index=True)
    live = compact_v2.live_compact_v2_cache(cache_by_key, tables, "dataset")

    active = live.checkout(10, tx_scope_id=100)
    assert active is live.cache
    pending_one_by_kind = {
        "tokens_loaded": True,
        "tokens_complete": True,
        "token_id_by_ref": {"Organization/n1": 1},
        "next_token_id": 2,
    }
    on_commit_1, on_rollback_1 = live.record_pending(10, 11, 100, pending_one_by_kind)
    # Same uncommitted transaction writing a second batch must bypass shared cache.
    assert live.checkout(11, tx_scope_id=100) is None
    assert not live.cache.is_token_cache_loaded
    on_rollback_1()
    assert live.committed_ordinal is None and not live.cache.is_token_cache_loaded

    # Re-stage and commit cleanly.
    on_commit_1, _on_rollback_1 = live.record_pending(10, 11, 101, pending_one_by_kind)
    on_commit_1()
    assert live.committed_ordinal == 11 and live.cache.token_id_by_ref == {"Organization/n1": 1}

    # Cross-transaction MVCC handoff: tx 103 observes ordinal 12 before tx 102's post-commit hook runs.
    pending_two_by_kind = {"token_id_by_ref": {"Organization/n2": 2}, "next_token_id": 3}
    on_commit_2, _on_rollback_2 = live.record_pending(11, 12, 102, pending_two_by_kind)
    handed_off = live.checkout(12, tx_scope_id=103)
    assert handed_off is live.cache and live.committed_ordinal == 12
    assert live.cache.token_id_by_ref == {"Organization/n1": 1, "Organization/n2": 2}
    # Late post-commit hook from tx 102 is a safe no-op.
    on_commit_2()
    assert live.committed_ordinal == 12

    # Bounded dataset store evicts oldest entries beyond _MAX_LIVE_CACHE_DATASETS.
    monkeypatch.setattr(compact_v2, "_MAX_LIVE_CACHE_DATASETS", 2)
    bounded_cache_by_key = {}
    compact_v2.live_compact_v2_cache(bounded_cache_by_key, tables, "ds-1")
    compact_v2.live_compact_v2_cache(bounded_cache_by_key, tables, "ds-2")
    compact_v2.live_compact_v2_cache(bounded_cache_by_key, tables, "ds-3")
    assert len(bounded_cache_by_key) == 2


def test_live_compact_v2_cache_catches_up_after_uncached_commits():
    """Keep committed lookups on a forward ordinal jump; reset only when the ordinal moves backwards."""
    live = compact_v2.LiveCompactV2Cache()
    live.cache.token_id_by_ref.update({"Organization/n1": 1, "Organization/n2": 2})
    live.cache.next_token_id = 3
    live.committed_ordinal = 12
    # Uncached commits (later batches of one transaction) advance the ordinal: keep lookups, drop counters.
    live.cache.is_token_cache_loaded = live.cache.is_token_cache_complete = True
    live.cache.next_set_id = live.cache.next_shared_block_ordinal = 7
    caught_up = live.checkout(99, tx_scope_id=104)
    assert caught_up is live.cache and live.committed_ordinal == 99
    assert caught_up.is_token_cache_loaded and not caught_up.is_token_cache_complete
    assert caught_up.token_id_by_ref == {"Organization/n1": 1, "Organization/n2": 2}
    assert (caught_up.next_token_id, caught_up.next_set_id, caught_up.next_shared_block_ordinal) == (None,) * 3

    # A staged commit whose prior ordinal is behind still lands its committed lookups after catching up.
    on_commit_3, _on_rollback_3 = live.record_pending(99, 120, 105, {"token_id_by_ref": {"Organization/n3": 3}})
    live.committed_ordinal = 98
    assert live.checkout(120, tx_scope_id=106) is live.cache and live.committed_ordinal == 120
    assert live.cache.token_id_by_ref["Organization/n3"] == 3 and live.cache.next_token_id is None
    on_commit_3()

    # An ordinal moving backwards means different storage: reset cleanly.
    reset_cache = live.checkout(5, tx_scope_id=107)
    assert live.committed_ordinal is None and not reset_cache.is_token_cache_loaded


@pytest.mark.asyncio
async def test_v2_token_cache_fast_path_and_capped_body_miss(monkeypatch):
    """Avoid DB queries on complete token cache hits and skip secondary hashes on capped body misses."""
    tables = _v2_tables(with_index=True)
    connection = AsyncMock()
    cache = compact_v2.CompactV2Cache(
        token_id_by_ref={"Organization/n1": 1, "HealthcareService/s1": 2},
        next_token_id=3,
        is_token_cache_loaded=True,
        is_token_cache_complete=True,
    )
    token_by_ref, new_tokens, pending = await compact_v2._resolve_v2_tokens(
        connection, tables, "dataset", {"Organization/n1", "HealthcareService/s1"}, cache=cache
    )
    assert token_by_ref is cache.token_id_by_ref and new_tokens == [] and pending == {}
    connection.fetch.assert_not_awaited()
    connection.fetchval.assert_not_awaited()

    monkeypatch.setattr(compact_v2, "_MAX_CACHED_BODIES", 1)
    body_hit = '{"a":1}'
    hit_hash = b"1" * 32
    miss_hash = b"2" * 32
    cache.body_loc_by_hash[hit_hash] = (0, 0, compact_v2.hashlib.blake2b(body_hit.encode(), digest_size=16).digest())
    loc_by_hash, unchecked_by_hash, pending_by_hash = compact_v2._partition_cached_v2_bodies(
        {hit_hash: body_hit, miss_hash: '{"b":2}'}, cache
    )
    assert loc_by_hash == {hit_hash: (0, 0)}
    assert unchecked_by_hash == {miss_hash: '{"b":2}'}
    assert pending_by_hash == {}


@pytest.mark.asyncio
async def test_v2_token_cache_after_catch_up_never_reloads_full_map():
    """A caught-up cache looks up only misses by index and re-reads the next id, never the full token map."""
    tables = _v2_tables(with_index=True)
    live = compact_v2.LiveCompactV2Cache()
    live.cache.token_id_by_ref.update({"Organization/n1": 1})
    live.cache.is_token_cache_loaded = live.cache.is_token_cache_complete = True
    live.committed_ordinal = 10
    cache = live.checkout(14, tx_scope_id=1)
    connection = AsyncMock()
    connection.fetch.return_value = [{"token_id": 2, "reference_text": "Organization/n2"}]
    connection.fetchval.return_value = 2
    token_by_ref, new_tokens, pending = await compact_v2._resolve_v2_tokens(
        connection, tables, "dataset", {"Organization/n1", "Organization/n2", "Organization/n3"}, cache=cache
    )
    assert token_by_ref == {"Organization/n1": 1, "Organization/n2": 2, "Organization/n3": 3}
    assert [row[1:3] for row in new_tokens] == [(3, "Organization/n3")]
    assert pending["next_token_id"] == 4 and "tokens_loaded" not in pending
    issued_statements = [
        call.args[0] for call in (*connection.fetch.await_args_list, *connection.fetchval.await_args_list)
    ]
    assert not any("ORDER BY token_id" in sql for sql in issued_statements)
    assert any("reference_text=ANY" in sql for sql in issued_statements)


@pytest.mark.asyncio
async def test_relational_token_validation_avoids_jsonb_agg():
    """Keep compact-v2 and shared-body token validation purely relational without 256 MB JSONB caps."""
    from process import provider_directory_compact_source_completion as compact_completion

    tables = _v2_tables(with_index=True)
    connection = AsyncMock()
    connection.fetchval.return_value = False
    await compact_v2.validate_v2_storage(connection, tables, f"SELECT * FROM {tables.relation('aliases')}", "dataset")
    emitted_queries = [call.args[0] for call in connection.fetchval.await_args_list]
    assert emitted_queries
    assert all("jsonb_object_agg" not in sql for sql in emitted_queries)
    assert any("to_jsonb(t.reference_text)::text" in sql for sql in emitted_queries)

    chunk_sql = compact_completion._shared_body_tid_chunk_sql('"s"."rt"', '"s"."sb"', " AND ctid<$2::text::tid")
    assert "jsonb_object_agg" not in chunk_sql
    assert "to_jsonb(t.reference_text)::text" in chunk_sql


@pytest.mark.asyncio
async def test_reference_set_validation_keeps_temp_independent_of_alias_count():
    """Usage groups bare set ids without nested loops; hashes encode one set at a time; settings restore."""
    from unittest.mock import call

    tables = _v2_tables(with_index=True)
    setting_by_show = {"SHOW enable_nestloop": "on", "SHOW work_mem": "64MB"}
    connection = AsyncMock()
    connection.fetchval.side_effect = lambda sql, *args: setting_by_show.get(sql, False)
    await compact_v2._validate_v2_reference_sets(
        connection, '"s"."rs"', '"s"."rt"', f"SELECT * FROM {tables.relation('aliases')}", "dataset"
    )
    set_config = "SELECT set_config($1,$2,true)"
    assert connection.execute.await_args_list == [
        call(set_config, "enable_nestloop", "off"),
        call(set_config, "work_mem", "256MB"),
        call(set_config, "enable_nestloop", "on"),
        call(set_config, "work_mem", "64MB"),
    ]
    exists_sqls = [awaited.args[0] for awaited in connection.fetchval.await_args_list if "EXISTS" in awaited.args[0]]
    usage_sql, hash_sql = exists_sqls
    assert "SELECT DISTINCT v.set_id FROM aliases a" in usage_sql
    assert "USING(set_id)" in usage_sql
    assert "CROSS JOIN LATERAL (SELECT count(t.token_id)" in hash_sql
    assert "GROUP BY" not in hash_sql


@pytest.mark.asyncio
async def test_shared_index_validation_uses_block_merge_and_restores_settings():
    """Shared-index validation groups by block ordinal for merge join instead of nested-loop lookups."""
    from unittest.mock import call

    setting_by_show = {
        "SHOW work_mem": "64MB",
        "SHOW enable_hashjoin": "on",
        "SHOW enable_hashagg": "on",
        "SHOW enable_nestloop": "on",
    }
    connection = AsyncMock()
    connection.fetchval.side_effect = lambda sql, *args: setting_by_show.get(
        sql,
        0 if "sum(cardinality" in sql or ("count(*)" in sql and ">0" not in sql) else False,
    )
    await compact_v2._validate_v2_shared_index(connection, '"s"."sb"', '"s"."si"', "dataset")
    set_config = "SELECT set_config($1,$2,true)"
    assert connection.execute.await_args_list == [
        call(set_config, "work_mem", "256MB"),
        call(set_config, "enable_hashjoin", "off"),
        call(set_config, "enable_hashagg", "off"),
        call(set_config, "enable_nestloop", "off"),
        call(set_config, "work_mem", "64MB"),
        call(set_config, "enable_hashjoin", "on"),
        call(set_config, "enable_hashagg", "on"),
        call(set_config, "enable_nestloop", "on"),
    ]
    emitted_sqls = [awaited.args[0] for awaited in connection.fetchval.await_args_list]
    join_sql = next(sql for sql in emitted_sqls if "WITH si_blocks AS" in sql)
    assert "GROUP BY shared_block_ordinal" in join_sql
    assert "SELECT count(*)>0 FROM" in join_sql
    assert "USING(shared_block_ordinal)" in join_sql
    assert "WHERE sb.dataset_id=$1" in join_sql
    assert "SELECT EXISTS(" not in join_sql


def test_fhir_canonical_payload_strips_postgres_nuls_without_colliding_keys():
    """Strip PostgreSQL-incompatible NUL values without merging resource IDs or colliding object keys."""
    import importlib

    fhir = importlib.import_module("process.provider_directory_fhir")
    practitioner_rows = fhir._endpoint_dataset_resource_rows(
        fhir.ProviderDirectoryPractitioner,
        [
            {"resource_id": "prac-1", "full_name": "Jane\x00 Doe", "given_names": ["Jane\x00"]},
            {"resource_id": "prac-\x001", "full_name": "Other\x00 Person"},
            {
                "resource_id": "prac-2",
                "city": "Metro",
                "ci\x00ty": "Other",
                "addresses": [{"city": "A", "ci\x00ty": "B"}],
            },
        ],
        dataset_id="pdds_test",
        resource_hash_contract=fhir.DEFAULT_RESOURCE_HASH_CONTRACT,
    )
    rows_by_id = {practitioner_row["resource_id"]: practitioner_row for practitioner_row in practitioner_rows}
    assert set(rows_by_id) == {"prac-1", "prac-\x001", "prac-2"}
    assert rows_by_id["prac-1"]["payload_json"]["full_name"] == "Jane Doe"
    assert rows_by_id["prac-1"]["payload_json"]["given_names"] == ["Jane"]
    assert rows_by_id["prac-2"]["payload_json"]["city"] == "Metro"
    assert rows_by_id["prac-2"]["payload_json"]["ci\x00ty"] == "Other"
    assert rows_by_id["prac-2"]["payload_json"]["addresses"] == [{"city": "A", "ci\x00ty": "B"}]
    assert len(compact_v2.prepare_v2_batch_rows("pdds_test", [rows_by_id["prac-1"]]).row_metas) == 1
    for invalid_resource_id in ("prac-\x001", "prac-2"):
        with pytest.raises(candidate.GenericCandidateError, match="nul_character_unsupported"):
            compact_v2.prepare_v2_batch_rows("pdds_test", [rows_by_id[invalid_resource_id]])


@pytest.mark.parametrize(
    "bad_row",
    [
        resource("bad-body", full_name="Jane\x00 Doe"),
        resource("bad-slash-nul", full_name="Jane\\\x00 Doe"),
        resource("bad-prov", fhir_meta={"note": "bad\x00"}),
        resource("bad-url", resource_url="https://bad\x00.example/PractitionerRole/bad-url"),
        resource("bad-\x00id", full_name="Jane Doe"),
        resource("bad-net", network_refs=["Organization/net\x00-1"]),
        resource("bad-svc", healthcare_service_refs=["HealthcareService/svc\x00-1"]),
    ],
)
def test_compact_v2_rejects_raw_nuls_and_allows_literal_escapes(bad_row):
    """Fail fast on raw NUL bytes in body, provenance, extracted URL prefixes, IDs, or ref tokens."""
    with pytest.raises(candidate.GenericCandidateError, match="nul_character_unsupported"):
        compact_v2.prepare_v2_batch_rows("dataset", [bad_row])
    literal_row = resource("literal-escape", note=r"\u0000", other=r"\\u0000")
    assert len(compact_v2.prepare_v2_batch_rows("dataset", [literal_row]).row_metas) == 1
