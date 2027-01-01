# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for NPI-ordered name+location EXISTS paging and direct lateral hydration."""

from __future__ import annotations

import types
from unittest.mock import AsyncMock

import pytest

from api.endpoint import npi as npi_module
from api.endpoint.npi import get_all
from tests.test_npi_all_names_like import FakeAcquire, RecordingConnection


def _split_page_and_hydration_sql(page_sql: str) -> tuple[str, str]:
    """Split a rendered /api/v1/npi/all SQL statement into page_npis and sub_s sections."""
    page_part, hydration_part = page_sql.split("sub_s AS (", 1)
    return page_part, hydration_part


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("query_args", "expected_cte"),
    [
        ({"name_like": "smith", "state": "NY", "include_total": "false"}, "filtered_npi"),
        ({"name_like": "smith", "city": "Oklahoma City", "state": "OK", "include_total": "false"}, "filtered_npi"),
        ({"q": "smith", "state": "NY", "include_total": "false"}, "filtered_npi"),
        ({"last_name": "smith", "state": "NY", "include_total": "false"}, "filtered_npi"),
        ({"first_name": "alex", "state": "TX", "include_total": "false"}, "filtered_npi"),
        ({"organization_name": "clinic", "state": "CA", "include_total": "false"}, "filtered_npi"),
        (
            {"name_like": "smith", "state": "OK", "codes": "207Q00000X", "include_total": "false"},
            "taxonomy_matched_npi",
        ),
        (
            {"name_like": "smith", "state": "OK", "classification": "Family Medicine", "include_total": "false"},
            "taxonomy_matched_npi",
        ),
    ],
)
async def test_get_all_name_location_uses_sorted_exists_and_direct_hydration(
    monkeypatch,
    query_args: dict[str, str],
    expected_cte: str,
):
    """Drive broad name+location pages from sorted name CTE via EXISTS and hydrate directly."""
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))

    await get_all(types.SimpleNamespace(args={"limit": "10", "start": "0", **query_args}))

    page_sql = next(sql for sql, _params in conn.sql_calls if "page_npis AS" in sql)
    page_section, hydration_section = _split_page_and_hydration_sql(page_sql)
    normalized_page = " ".join(page_section.split())
    normalized_hydration = " ".join(hydration_section.split())

    assert f"FROM {expected_cte} AS ranked ORDER BY ranked.npi ASC OFFSET 0 ) AS fn" in normalized_page
    assert "WHERE EXISTS ( SELECT 1 FROM mrf.entity_address_unified AS c" in normalized_page
    assert "COALESCE(c.npi, c.inferred_npi) = fn.npi" in normalized_page
    assert "OFFSET 0 ) ORDER BY fn.npi ASC LIMIT :limit OFFSET :start" in normalized_page
    assert "FROM mrf.entity_address_unified as c WHERE" in normalized_hydration
    assert "filtered_npi" not in normalized_hydration
    assert "taxonomy_matched_npi" not in normalized_hydration


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "query_args",
    [
        {"name_like": "smith", "zip_code": "10001", "include_total": "false"},
        {"name_like": "smith", "phone": "(312) 555-1212", "include_total": "false"},
        {
            "name_like": "smith",
            "address_key": "11111111-1111-1111-1111-111111111111",
            "include_total": "false",
        },
        {"name_like": "smith", "plan_network": "42", "include_total": "false"},
        {"entity_type_code": "1", "state": "NY", "include_total": "false"},
        {"q": "smith", "state": "NY", "order_by": "relevance", "include_total": "false"},
    ],
)
async def test_get_all_selective_or_non_name_queries_preserve_existing_page_strategy(
    monkeypatch,
    query_args: dict[str, str],
):
    """Keep selective address-index joins and non-name plans while keeping direct lateral hydration."""
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))

    await get_all(types.SimpleNamespace(args={"limit": "10", "start": "0", **query_args}))

    page_sql = next(sql for sql, _params in conn.sql_calls if "page_npis AS" in sql)
    page_section, hydration_section = _split_page_and_hydration_sql(page_sql)

    assert "AS ranked ORDER BY ranked.npi ASC" not in page_section
    assert "FROM mrf.entity_address_unified as c" in hydration_section
    assert "filtered_npi" not in hydration_section
    assert "taxonomy_matched_npi" not in hydration_section
    if "phone" in query_args:
        assert "phone_candidates" in hydration_section
