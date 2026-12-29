# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import os
import sys
from pathlib import Path

import pytest

TEST_ENV_DEFAULTS = {
    "HLTHPRT_LOG_CFG": str(Path(__file__).resolve().parents[1] / "logging.yaml"),
    "HLTHPRT_DB_DRIVER": "asyncpg",
    "HLTHPRT_DB_HOST": "127.0.0.1",
    "HLTHPRT_DB_PORT": "5432",
    "HLTHPRT_DB_USER": "postgres",
    "HLTHPRT_DB_PASSWORD": "",
    "HLTHPRT_DB_DATABASE": "healthporta",
    "HLTHPRT_DB_SCHEMA": "mrf",
    "HLTHPRT_DB_POOL_MIN_SIZE": "1",
    "HLTHPRT_DB_POOL_MAX_SIZE": "5",
    "HLTHPRT_DB_ECHO": "False",
    "HLTHPRT_REDIS_ADDRESS": "redis://127.0.0.1:6379",
    "HLTHPRT_PTG2_SOURCE_IMPORT_LOCK_ENABLED": "false",
}

for key, value in TEST_ENV_DEFAULTS.items():
    os.environ.setdefault(key, value)


@pytest.fixture(autouse=True)
def inline_cms_npd_stage_workers(monkeypatch):
    from process import provider_directory_cms_npd as cms_npd

    monkeypatch.setattr(cms_npd, "DEFAULT_STAGE_WORKERS", 0)


@pytest.fixture(autouse=True)
def skip_cms_directory_profile_read(monkeypatch):
    # Profile loader tests stub their own sources; the CMS directory read needs a database.
    profile_module = sys.modules.get("api.provider_profile")
    if profile_module is not None:

        async def no_directory_projection(npi):
            return None

        async def no_enrichment_projections(npi):
            return []

        monkeypatch.setattr(profile_module, "fetch_cms_npd_projection", no_directory_projection)
        monkeypatch.setattr(profile_module, "fetch_cms_facility_affiliation_projection", no_directory_projection)
        monkeypatch.setattr(profile_module, "fetch_nationwide_enrichment_projections", no_enrichment_projections)
        monkeypatch.setattr(profile_module, "fetch_cms_utilization_projection", no_directory_projection)
        monkeypatch.setattr(profile_module, "fetch_cms_fact_profile_projections", no_enrichment_projections)


@pytest.fixture(autouse=True)
def clear_npi_detail_response_cache():
    # Unrelated tests should not load the endpoint just to clear an empty cache.
    def _clear_module(module):
        module._NPI_DETAIL_RESPONSE_CACHE.clear()
        for attr_name in (
            "_NPI_DETAIL_RESPONSE_CACHE_MERGED",
            "_NPI_DETAIL_RESPONSE_CACHE_PROMOTED",
            "_NPI_DETAIL_RESPONSE_CACHE_LOCATIONS",
        ):
            if hasattr(module, attr_name):
                getattr(module, attr_name).clear()

    npi_module = sys.modules.get("api.endpoint.npi")
    if npi_module is not None:
        _clear_module(npi_module)
    yield
    if npi_module is not None:
        _clear_module(npi_module)
    current_module = sys.modules.get("api.endpoint.npi")
    if current_module is not None and current_module is not npi_module:
        _clear_module(current_module)


@pytest.fixture(autouse=True)
def clear_geo_and_organization_caches():
    def _clear_loaded():
        geo_module = sys.modules.get("api.endpoint.geo")
        if geo_module is not None:
            geo_module._GEO_STATES_CACHE.clear()
            geo_module._GEO_ZIP_CACHE.clear()
            if hasattr(geo_module, "_GEO_STATE_CITIES_CACHE"):
                geo_module._GEO_STATE_CITIES_CACHE.clear()
        clinical_module = sys.modules.get("api.endpoint.clinical")
        if clinical_module is not None and hasattr(clinical_module, "_RELATIONSHIP_PAGE_CACHE"):
            clinical_module._RELATIONSHIP_PAGE_CACHE.clear()
        epochs_module = sys.modules.get("api.serving_epochs")
        if epochs_module is not None and hasattr(epochs_module, "clear_serving_epochs_cache"):
            epochs_module.clear_serving_epochs_cache()
        hospital_status_module = sys.modules.get("api.hospital_price_status")
        if hospital_status_module is not None and hasattr(hospital_status_module, "clear_hospital_price_status_cache"):
            hospital_status_module.clear_hospital_price_status_cache()
        org_module = sys.modules.get("process.registry_serving_organization_read")
        if org_module is not None and hasattr(org_module, "_ORGANIZATION_READ_CACHE"):
            org_module._ORGANIZATION_READ_CACHE.clear()
        if org_module is not None and hasattr(org_module, "_ORGANIZATION_SNAPSHOT_CACHE"):
            org_module._ORGANIZATION_SNAPSHOT_CACHE.clear()
        pin_module = sys.modules.get("process.network_published_api_pin")
        if pin_module is not None and hasattr(pin_module, "_PUBLISHED_METADATA_MANIFEST_CACHE"):
            pin_module._PUBLISHED_METADATA_MANIFEST_CACHE.clear()
        site_module = sys.modules.get("api.endpoint.site_intelligence")
        if site_module is not None and hasattr(site_module, "_ECONOMICS_STATE_CACHE"):
            site_module._ECONOMICS_STATE_CACHE.clear()
        plan_member_module = sys.modules.get("api.plan_member_read")
        if plan_member_module is not None and hasattr(plan_member_module, "clear_plan_member_count_cache"):
            plan_member_module.clear_plan_member_count_cache()

    _clear_loaded()
    yield
    _clear_loaded()


@pytest.fixture(autouse=True)
def clear_ptg2_price_hydration_cache():
    from api.ptg2_price_hydration_cache import PRICE_HYDRATION_CACHE

    PRICE_HYDRATION_CACHE.clear()
    yield
    PRICE_HYDRATION_CACHE.clear()


@pytest.fixture(autouse=True)
def read_addresses_without_provider_geo_search(request, monkeypatch):
    # Nearby handlers look up the all-address projection and importers rebuild it after publishing; stubbed
    # sessions would answer those calls. Tests that exercise the projection opt in with @pytest.mark.provider_geo_search.
    if request.node.get_closest_marker("provider_geo_search") is not None:
        return

    from api import provider_geo_search
    from process import provider_geo_search as provider_geo_search_builder

    async def no_projection(*_args, **_kwargs):
        return None

    monkeypatch.setattr(provider_geo_search, "current_provider_geo_search", no_projection)
    monkeypatch.setattr(provider_geo_search_builder, "refresh_after_publication", no_projection)


@pytest.fixture(autouse=True)
def freeze_specialty_resolution_cache():
    # Endpoint handlers lazily refresh the shared specialty cache from the DB;
    # unit tests stub sessions with queued results, so a refresh would consume
    # from the queue and shift every subsequent stubbed query. Mark the cache
    # fresh so only tests that target it (via their own instances or an
    # explicit monkeypatch) exercise the DB tier.
    import time

    from api import provider_specialty_filters as psf_module

    cache = psf_module._SPECIALTY_RESOLUTION_CACHE
    previous_loaded_at = cache._loaded_at
    cache._loaded_at = time.monotonic()
    yield
    cache._loaded_at = previous_loaded_at
