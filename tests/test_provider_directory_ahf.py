# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""AIDS Healthcare Foundation public Plan-Net directory registration."""

import importlib

from api.provider_directory_sources import provider_directory_source_catalog

importer = importlib.import_module("process.provider_directory_fhir")

AHF_BASE = "https://gateway.1up.health/v1/ahf/r4/public"
AHF_SOURCE_ID = "pdfhir_ce28772fb23a99c4ea6b4814"


def _ahf_source(monkeypatch) -> dict:
    monkeypatch.setattr(importer, "_remote_supplemental_catalogs", lambda **_kwargs: ([], {}))
    seed_rows, _metrics = importer._seed_rows_from_supplemental_catalogs(source_query="AIDS Healthcare Foundation")
    assert len(seed_rows) == 1
    return importer._source_row_from_seed(seed_rows[0])


def test_ahf_seed_identity_and_catalog_entry(monkeypatch):
    ahf_source = _ahf_source(monkeypatch)
    catalog_entry = next(
        catalog_item
        for catalog_item in provider_directory_source_catalog()["items"]
        if catalog_item["entry_id"] == "ahf"
    )

    assert ahf_source["source_id"] == AHF_SOURCE_ID
    assert ahf_source["canonical_api_base"] == AHF_BASE
    assert catalog_entry["source_ids"] == [AHF_SOURCE_ID]
    assert catalog_entry["runnable"] is True


def test_ahf_uses_durable_same_collection_checkpoints(monkeypatch):
    ahf_source = _ahf_source(monkeypatch)

    assert importer._source_metadata(ahf_source)["provider_directory_pagination_same_collection"] is True
    assert importer._pagination_checkpoint_scope_identity(ahf_source, [AHF_SOURCE_ID]) is not None


def test_ahf_requests_full_one_hundred_row_pages(monkeypatch):
    ahf_source = _ahf_source(monkeypatch)

    for resource_type in importer._source_metadata(ahf_source)["provider_directory_supported_resources"]:
        assert importer._source_resource_page_count(ahf_source, resource_type, 1000) == 100
