# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL parity tests for CompactResourceReader edition loading and paged token lookups."""

import json

import pytest

from process import provider_directory_compact_edition as edition
from process import provider_directory_compact_reader as compact_reader
from tests.test_provider_directory_compact_v2_postgres import (
    _publish_v2_and_flat_schemas,
    _sample_observations,
    _v2_storage,
)

pytestmark = pytest.mark.asyncio


async def _drain_compact_pages(connection, reader, page_limit):
    collected_entries = []
    cursor = None
    while True:
        after_type, after_id = cursor if cursor is not None else (None, None)
        page_entries, next_cursor, raw_count = await reader.fetch_dataset_page(
            connection, after_type, after_id, page_limit, payload_key="payload_json"
        )
        assert raw_count == len(page_entries)
        if not page_entries:
            return collected_entries
        collected_entries.extend(page_entries)
        cursor = next_cursor


async def _fetch_view_entries(connection, schema_name):
    view_entries = await connection.fetch(
        "SELECT dataset_id,resource_type,resource_id,payload_hash,payload_json::text AS payload_json,"
        f'acquired_resource_sha256 FROM "{schema_name}".provider_directory_dataset_resource '
        'WHERE dataset_id=$1 ORDER BY resource_type COLLATE "C",resource_id COLLATE "C"',
        "dataset",
    )
    return [dict(view_entry) for view_entry in view_entries]


def _normalize_entries(entries):
    return [
        (
            entry["dataset_id"],
            entry["resource_type"],
            entry["resource_id"],
            entry["payload_hash"],
            entry["acquired_resource_sha256"],
            json.loads(entry["payload_json"]),
        )
        for entry in entries
    ]


async def test_compact_edition_reader_matches_view_preloaded_and_paged():
    """Published compact-v2 editions match the SQL view identically both under and above the token cap."""
    distinct_entries = [entry for index, entry in enumerate(_sample_observations()) if index != 1]
    async with _v2_storage() as (connection, tables):
        await _publish_v2_and_flat_schemas(connection, tables, distinct_entries)
        expected = _normalize_entries(await _fetch_view_entries(connection, "compact_v2_test"))

        preloaded = await compact_reader.load_compact_edition_reader(
            connection, "compact_v2_test", "dataset", max_tokens=1_000
        )
        assert preloaded is not None and preloaded.tokens_relation is None
        preloaded_entries = await _drain_compact_pages(connection, preloaded, page_limit=2)
        assert _normalize_entries(preloaded_entries) == expected

        paged = await compact_reader.load_compact_edition_reader(
            connection, "compact_v2_test", "dataset", max_tokens=2, batch_size=2
        )
        assert paged is not None and paged.tokens_relation is not None
        assert paged.token_json_by_id == {}
        paged_entries = await _drain_compact_pages(connection, paged, page_limit=100)
        assert _normalize_entries(paged_entries) == expected
        assert len(paged.token_json_by_id) <= 2

        plain_reader = await compact_reader.load_compact_edition_reader(connection, "plain_v2_test", "dataset")
        assert plain_reader is None


async def test_compact_edition_reader_paged_drops_missing_token_entries():
    """Paged token lookup preserves exact missing-token rejection semantics without crashing."""
    distinct_entries = [entry for index, entry in enumerate(_sample_observations()) if index != 1]
    async with _v2_storage() as (connection, tables):
        await _publish_v2_and_flat_schemas(connection, tables, distinct_entries)
        tx = connection.transaction()
        await tx.start()
        try:
            await connection.execute(
                f"DELETE FROM compact_v2_test.{edition.REFERENCE_TOKENS} WHERE reference_text='Organization/net-a'"
            )
            paged = await compact_reader.load_compact_edition_reader(
                connection, "compact_v2_test", "dataset", max_tokens=2, batch_size=2
            )
            assert paged is not None and paged.tokens_relation is not None
            page_entries, _, raw_count = await paged.fetch_dataset_page(
                connection, None, None, 100, payload_key="payload_json"
            )
            view_entries = await _fetch_view_entries(connection, "compact_v2_test")
            assert raw_count == len(distinct_entries)
            assert len(page_entries) == len(view_entries) < raw_count
            assert _normalize_entries(page_entries) == _normalize_entries(view_entries)
        finally:
            await tx.rollback()
