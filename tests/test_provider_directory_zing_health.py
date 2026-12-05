# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Zing Health public Plan-Net directory registration."""

from __future__ import annotations

import asyncio
import contextvars
import importlib
import json
from pathlib import Path
from types import SimpleNamespace

from process import provider_directory_source_selection as source_selection

directory = importlib.import_module("process.provider_directory_fhir")
_REPO_ROOT = Path(__file__).resolve().parents[1]
_SOURCE_ID = "pdfhir_a028e800fc0fab7709cddd4f"


def _spec(name):
    return json.loads((_REPO_ROOT / "specs" / name).read_text())


def test_zing_health_seed_identity_and_checkpoints():
    """The seed row keeps its stable source ID and resumes from durable checkpoints."""
    seed_row = next(
        entry
        for entry in _spec("provider_directory_supplemental_sources.json")
        if entry.get("id") == "zing-health-public-provider-directory"
    )
    assert directory._stable_source_id(seed_row) == _SOURCE_ID
    assert seed_row["api_base"] == source_selection.ZING_HEALTH_API_BASE
    assert seed_row["metadata_json"]["provider_directory_pagination_same_collection"] is True

    manifest_entry = next(
        entry
        for entry in _spec("provider_directory_endpoint_acquisition_manifest.json")["entries"]
        if entry["entry_id"] == "zing-health"
    )
    assert manifest_entry["source_ids"] == [_SOURCE_ID]
    assert manifest_entry["canonical_base"] == source_selection.ZING_HEALTH_API_BASE

    source_record_by_field = {**seed_row, "canonical_api_base": seed_row["api_base"]}
    assert directory._pagination_checkpoint_scope_identity(source_record_by_field, [_SOURCE_ID]) is not None


def test_same_collection_fetch_requests_gzip():
    """Same-collection pages keep byte-exact cursors and opt into gzip transfer."""
    calls = []

    async def fetch(session, url, **options_by_name):
        calls.append((session, url, options_by_name))
        return 200, {"resourceType": "Bundle"}, None, 1

    pinned_session = contextvars.ContextVar("pinned_session", default="session")
    fake_directory = SimpleNamespace(
        _SOURCE_HTTP_PINNED_ANONYMOUS_SESSION=pinned_session,
        _fetch_json_with_source_session=fetch,
        _source_metadata=lambda source_record: source_record["metadata_json"],
    )
    seed_row = next(
        entry
        for entry in _spec("provider_directory_supplemental_sources.json")
        if entry.get("id") == "zing-health-public-provider-directory"
    )
    page_url = f"{source_selection.ZING_HEALTH_API_BASE}/PractitionerRole?_count=100&_after=abc%3D"

    asyncio.run(source_selection.fetch_same_collection(fake_directory, seed_row, page_url, timeout=30))

    assert calls == [
        (
            "session",
            page_url,
            {"timeout": 30, "allow_redirects": False, "preserve_url_bytes": True, "allow_gzip": True},
        )
    ]
