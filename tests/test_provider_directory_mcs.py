# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""MCS Classicare uses the common checkpointed same-collection REST contract with gzip."""

import importlib
import json
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

directory = importlib.import_module("process.provider_directory_fhir")
MCS_BASE = "https://gateway.1up.health/v1/mcs/r4/public"
SUPPLEMENTAL_PATH = Path(__file__).parents[1] / "specs/provider_directory_supplemental_sources.json"


def _mcs_source_record():
    seed_rows = json.loads(SUPPLEMENTAL_PATH.read_text())
    return directory._source_row_from_seed(next(row for row in seed_rows if row["api_base"] == MCS_BASE))


def test_mcs_uses_checkpointed_hundred_row_rest_contract():
    source_record = _mcs_source_record()
    metadata = source_record["metadata_json"]

    assert source_record["source_id"] == "pdfhir_00acc07f058fe59d9130639a"
    assert MCS_BASE in directory.PAGINATION_CHECKPOINT_API_BASES
    assert directory._resource_acquisition_blocked_reason(source_record) is None
    assert directory._is_source_bulk_export_requested(source_record, False) is False
    assert "Endpoint" not in metadata["provider_directory_supported_resources"]
    assert (
        metadata["provider_directory_expected_nonempty_resources"]
        == metadata["provider_directory_resource_fetch_order"]
    )
    start_url = directory._resource_start_url(source_record, "PractitionerRole", page_count=1000)
    assert start_url == MCS_BASE + "/PractitionerRole?_count=100"


@pytest.mark.asyncio
@pytest.mark.parametrize("is_gzip_enabled", [True, False])
async def test_same_collection_gzip_follows_metadata_opt_in(monkeypatch, is_gzip_enabled):
    source_record = _mcs_source_record()
    source_record["metadata_json"]["provider_directory_pagination_gzip"] = is_gzip_enabled
    fetch = AsyncMock(return_value=(200, {"resourceType": "Bundle"}, None, 1))
    monkeypatch.setattr(directory, "_fetch_json_with_source_session", fetch)
    token = directory._SOURCE_HTTP_PINNED_ANONYMOUS_SESSION.set(object())
    try:
        await directory.source_selection.fetch_same_collection(
            directory, source_record, MCS_BASE + "/Location?_count=100&_after=opaque", timeout=5
        )
    finally:
        directory._SOURCE_HTTP_PINNED_ANONYMOUS_SESSION.reset(token)

    assert fetch.await_args.kwargs.get("allow_gzip", False) is is_gzip_enabled
    assert fetch.await_args.kwargs["preserve_url_bytes"] is True
    assert fetch.await_args.kwargs["allow_redirects"] is False


@pytest.mark.parametrize("is_gzip_enabled", [True, False])
def test_proxied_requests_follow_the_same_gzip_opt_in(is_gzip_enabled):
    source_proxy = importlib.import_module("process.provider_directory_source_proxy")
    source_record = _mcs_source_record()
    source_record["metadata_json"]["provider_directory_pagination_gzip"] = is_gzip_enabled

    assert source_proxy._uses_proxy_gzip(directory, source_record, MCS_BASE) is is_gzip_enabled
