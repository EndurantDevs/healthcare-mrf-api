# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Wyoming Medicaid Provider Directory sequential scan concurrency."""

from __future__ import annotations

import importlib
import json
from pathlib import Path

from process import provider_directory_source_selection as source_selection

importer = importlib.import_module("process.provider_directory_fhir")

REPO_ROOT = Path(__file__).resolve().parents[1]
SUPPLEMENTAL_PATH = REPO_ROOT / "specs/provider_directory_supplemental_sources.json"
EXPECTED_WYOMING_SOURCE_ID = "pdfhir_72257bf04f7fb816c0ad6fb9"
EXPECTED_WYOMING_ENDPOINT_ID = "0b5102b54081d1cb6fc3f3cfdb3a45459f6e6fb03f2b93a2eeed00447768f62e"


def test_wyoming_supplemental_seed_caps_resource_scan_concurrency_and_preserves_identity():
    entries = json.loads(SUPPLEMENTAL_PATH.read_text(encoding="utf-8"))
    seed_row = next(entry for entry in entries if entry.get("id") == "wyoming-medicaid-provider-directory")

    source_row = importer._source_row_from_seed(seed_row)
    endpoint_rows = importer._attach_provider_directory_endpoint_ids([dict(source_row)])

    assert source_row["source_id"] == EXPECTED_WYOMING_SOURCE_ID
    assert source_row["canonical_api_base"] == importer.WYOMING_PROVIDER_DIRECTORY_BASE
    assert endpoint_rows[0]["endpoint_id"] == EXPECTED_WYOMING_ENDPOINT_ID
    assert importer._source_resource_scan_concurrency(source_row) == 1
    assert source_selection.linked_resource_concurrency(importer, source_row, 8) == 1


def test_wyoming_override_applies_sequential_concurrency_without_seed_metadata():
    seed_by_field = {
        "id": "wyoming-medicaid-provider-directory",
        "org_tin": "83-6001075",
        "org_name": "State of Wyoming",
        "plan_name": "Medicaid FFS",
        "source": "cms_sma_directory",
        "api_base": importer.WYOMING_PROVIDER_DIRECTORY_BASE,
    }

    source_row = importer._source_row_from_seed(seed_by_field)
    endpoint_rows = importer._attach_provider_directory_endpoint_ids([dict(source_row)])

    assert source_row["source_id"] == EXPECTED_WYOMING_SOURCE_ID
    assert endpoint_rows[0]["endpoint_id"] == EXPECTED_WYOMING_ENDPOINT_ID
    assert source_row["metadata_json"]["provider_directory_override"] == "wyoming_medicaid_public_providerdirectory"
    assert source_row["metadata_json"]["provider_directory_resource_scan_concurrency"] == 1
    assert source_row["metadata_json"]["provider_directory_supported_resources"] == list(importer.DEFAULT_RESOURCES)
    assert importer._source_resource_scan_concurrency(source_row) == 1
