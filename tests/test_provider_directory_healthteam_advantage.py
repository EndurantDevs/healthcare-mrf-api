# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""HealthTeam Advantage registers through the shared checkpointed same-collection contract."""

import copy
import importlib
import json
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_source_selection as selection

directory = importlib.import_module("process.provider_directory_fhir")
API_BASE = "https://gateway.1up.health/v1/healthteam-advantage/r4/public"
SOURCE_ID = "pdfhir_dbb43447f924f1262efe89d8"


def _source_record():
    rows = json.loads((Path(__file__).parents[1] / "specs/provider_directory_supplemental_sources.json").read_text())
    return directory._source_row_from_seed(next(row for row in rows if row["api_base"] == API_BASE))


def test_registration_uses_checkpointed_pages():
    source_record = _source_record()
    assert source_record["source_id"] == SOURCE_ID
    assert directory._resource_acquisition_blocked_reason(source_record) is None
    assert (
        directory._resource_start_url(source_record, "Location", page_count=1000) == API_BASE + "/Location?_count=100"
    )
    scope = directory._pagination_checkpoint_scope_identity(source_record, [SOURCE_ID])
    assert scope is not None and scope[0] == API_BASE
    entry = next(x for x in provider_directory_source_catalog()["items"] if x["source_ids"] == [SOURCE_ID])
    assert entry["runnable"] is True and entry["canonical_base"] == API_BASE


@pytest.mark.asyncio
@pytest.mark.parametrize("enabled", [True, False])
async def test_gzip_follows_source_opt_in(monkeypatch, enabled):
    source_record = copy.deepcopy(_source_record())
    if not enabled:
        source_record["metadata_json"].pop("provider_directory_pagination_gzip")
    fetch = AsyncMock(return_value=(200, {}, None, 0))
    monkeypatch.setattr(directory, "_fetch_json_with_source_session", fetch)
    token = directory._SOURCE_HTTP_PINNED_ANONYMOUS_SESSION.set(object())
    try:
        await selection.fetch_same_collection(directory, source_record, API_BASE + "/Location?_count=100", timeout=5)
    finally:
        directory._SOURCE_HTTP_PINNED_ANONYMOUS_SESSION.reset(token)
    options = fetch.await_args.kwargs
    assert options.get("allow_gzip", False) is enabled
    assert options["preserve_url_bytes"] is True and options["allow_redirects"] is False
