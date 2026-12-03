# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Keep baked Humana and Cigna directory seeds bound to their exact source and endpoint identities."""

from __future__ import annotations

import importlib
from unittest.mock import Mock

import pytest

from api.provider_directory_sources import provider_directory_source_catalog

importer = importlib.import_module("process.provider_directory_fhir")


@pytest.mark.parametrize(
    ("entry_id", "expected_source_id", "expected_base", "expected_endpoint_id"),
    [
        (
            "humana",
            "pdfhir_00a3d35311756763d420b0d6",
            "https://fhir.humana.com/api",
            "60aa8318264c6e4b05e2a3eb265120cf0441b7944a17fb9310f1080570223cfd",
        ),
        (
            "cigna",
            "pdfhir_46bcb068e81b0bc844e327e9",
            "https://fhir.cigna.com/ProviderDirectory/v1",
            "7765200c431a92ace4b64f46270bc1f6ec9e9f0c11e7c1d5128bcbcbd50a18ac",
        ),
    ],
)
def test_baked_seeds_resolve_humana_and_cigna_without_remote_io(
    monkeypatch, entry_id, expected_source_id, expected_base, expected_endpoint_id
):
    """Baked Humana and Cigna seeds resolve their exact identities without remote catalog calls."""
    unavailable = Mock(side_effect=AssertionError("remote catalog must not resolve baked sources"))
    monkeypatch.setattr(importer, "_remote_supplemental_catalogs", unavailable)
    monkeypatch.setattr(importer, "_reviewed_provider_directory_candidate_seed_rows", unavailable)
    monkeypatch.setattr(importer.urllib.request, "urlopen", unavailable)

    catalog_entry = next(
        catalog_row
        for catalog_row in provider_directory_source_catalog()["items"]
        if catalog_row["entry_id"] == entry_id
    )
    assert catalog_entry["source_ids"] == [expected_source_id]
    assert catalog_entry["canonical_base"] == expected_base

    seeds, _ = importer.source_selection.baked_seed_rows(importer)
    source_records = [importer._source_row_from_seed(seed) for seed in seeds]
    matches = [candidate for candidate in source_records if candidate["source_id"] == expected_source_id]
    assert len(matches) == 1
    source_record = matches[0]

    assert source_record["canonical_api_base"] == expected_base
    assert source_record["requires_registration"] is False
    assert source_record["auth_type"] == "none"
    assert importer._resource_acquisition_blocked_reason(source_record) is None

    endpoint = importer._provider_directory_api_endpoint_row(source_record)
    assert endpoint is not None
    assert endpoint["canonical_api_base"] == expected_base
    assert endpoint["endpoint_id"] == expected_endpoint_id

    selected, metrics = importer._select_resource_import_sources(
        [source_record],
        valid_source_ids={expected_source_id},
        open_only=True,
        include_auth_required=False,
        requested_resource_types=catalog_entry["resources"],
    )
    assert selected == [source_record]
    assert metrics["source_import_sources_selected"] == 1
    unavailable.assert_not_called()
