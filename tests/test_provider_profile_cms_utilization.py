# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit and composition tests for CMS Doctors & Clinicians procedure utilization (n0yb-util)."""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from datetime import datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from sqlalchemy.exc import DBAPIError

from api import provider_profile as profile_api
from api import provider_profile_cms_utilization as util_api
from api import provider_profile_snapshot as snapshot_api
from api.endpoint import npi as npi_api
from api.provider_profile_composer_parts import _existing_items_by_fhir_key
from tests.provider_profile_snapshot_test_support import (
    stub_provider_profile_snapshot as stub_provider_profile_snapshot,
)

SYNTHETIC_NPI = 1234567893


def _sample_utilization_rows() -> list[dict[str, object]]:
    return [
        {
            "year": 2026,
            "measure_cd": "Coronary artery bypass graft (CABG)",
            "count_display": "25",
            "prf_rate": 76.0,
            "source": "cms_n0yb-util",
            "updated_at": datetime(2026, 10, 2, 20, 21, 4),
        },
        {
            "year": 2026,
            "measure_cd": "Removal of the uterus",
            "count_display": "1-10",
            "prf_rate": None,
            "source": "cms_n0yb-util",
            "updated_at": datetime(2026, 10, 2, 20, 21, 4),
        },
        {
            "year": 2026,
            "measure_cd": "Cataract surgery",
            "count_display": "11E3",
            "prf_rate": 99.0,
            "source": "cms_n0yb-util",
            "updated_at": datetime(2026, 10, 2, 20, 21, 4),
        },
    ]


def test_parse_cms_utilization_count_preserves_ranges_exact_and_scientific_notation():
    """Preserve literal 1-10 ranges and SAS BEST4 scientific notation without fabricating exact counts."""
    suppressed, suppressed_flags = util_api.parse_cms_utilization_count("1-10")
    assert suppressed == {
        "count_display": "1-10",
        "count_min": 1,
        "count_max": 10,
        "precision": "suppressed_range",
    }
    assert "count_exact" not in suppressed
    assert suppressed_flags == ["cms_low_volume_suppressed"]

    exact, exact_flags = util_api.parse_cms_utilization_count("25")
    assert exact == {"count_display": "25", "count_exact": 25, "precision": "exact"}
    assert exact_flags == []

    scientific, sci_flags = util_api.parse_cms_utilization_count("11E3")
    assert scientific == {
        "count_display": "11E3",
        "count_approx": 11000,
        "is_scientific_approx": True,
        "precision": "scientific_rounded",
    }
    assert "count_exact" not in scientific
    assert sci_flags == ["cms_scientific_count_notation"]

    missing, missing_flags = util_api.parse_cms_utilization_count("")
    assert missing == {"precision": "not_reported"}
    assert missing_flags == []

    unparsed, unparsed_flags = util_api.parse_cms_utilization_count("UNKNOWN")
    assert unparsed == {"count_display": "UNKNOWN", "precision": "unparsed"}
    assert unparsed_flags == ["cms_count_unparsed"]


def _sample_fhir_profile() -> dict[str, Any]:
    return {
        "generation_id": "fhir-gen-util",
        "facts": {
            "service": {"items": [{"value": {"name": "Outpatient clinic"}, "source_ids": ["payer-a"]}]},
        },
        "sources": [{"source_id": "payer-a", "org_name": "Example Payer"}],
    }


def test_utilization_projection_and_composition_preserve_provenance():
    """Project n0yb-util rows into services without fabricating counts or mislabeling provenance."""
    projection = util_api.cms_utilization_projection(SYNTHETIC_NPI, _sample_utilization_rows())
    assert projection is not None
    assert projection["generation_id"] == "cms_n0yb-util:2026"
    assert projection["source"]["source_key"] == util_api.SOURCE_KEY
    assert projection["source"]["source_kind"] == util_api.SOURCE_KIND

    merged = profile_api.merge_state_profile_projection(SYNTHETIC_NPI, None, projection)
    profile = profile_api.compose_provider_profile(
        SYNTHETIC_NPI,
        state_projection=merged,
        fhir_profile=_sample_fhir_profile(),
    )
    assert profile is not None
    assert profile["categories"]["services"]["availability"] == "available"
    util_items = [
        fact_item
        for fact_item in profile["categories"]["services"]["items"]
        if fact_item["type"] == "cms_procedure_utilization"
    ]
    assert len(util_items) == 3
    by_category = {fact_item["value"]["procedure_category"]: fact_item for fact_item in util_items}

    uterus_item = by_category["Removal of the uterus"]
    assert uterus_item["value"]["count_display"] == "1-10"
    assert uterus_item["value"]["count_min"] == 1
    assert uterus_item["value"]["count_max"] == 10
    assert uterus_item["value"]["precision"] == "suppressed_range"
    assert "count_exact" not in uterus_item["value"]
    assert "national_percentile" not in uterus_item["value"]
    assert uterus_item["quality_flags"] == ["cms_low_volume_suppressed"]
    assert uterus_item["source_kinds"] == ["cms_doctors_utilization"]
    assert "1-10 Medicare procedures" in uterus_item["display"]

    cabg_item = by_category["Coronary artery bypass graft (CABG)"]
    assert cabg_item["value"]["count_exact"] == 25
    assert cabg_item["value"]["national_percentile"] == 76
    assert cabg_item["value"]["utilization_period"] == {
        "window": util_api.UTILIZATION_WINDOW,
        "reporting_year": 2026,
    }
    assert "76th national percentile" in cabg_item["display"]

    cataract_item = by_category["Cataract surgery"]
    assert cataract_item["value"]["count_display"] == "11E3"
    assert cataract_item["value"]["count_approx"] == 11000
    assert cataract_item["value"]["is_scientific_approx"] is True
    assert "99th national percentile" in cataract_item["display"]
    assert util_api.IMPORTANT_CONTEXT in profile["important_context"]
    assert profile["source_generations"]["cms-doctors-utilization"] == "cms_n0yb-util:2026"


def test_utilization_pagination_evidence_and_source_filtering():
    """Keep generation_id stable across category pagination and preserve utilization in source-filtered views."""
    projection = util_api.cms_utilization_projection(SYNTHETIC_NPI, _sample_utilization_rows())
    merged = profile_api.merge_state_profile_projection(SYNTHETIC_NPI, None, projection)
    fhir_profile_by_field = _sample_fhir_profile()
    full_profile = profile_api.compose_provider_profile(
        SYNTHETIC_NPI,
        state_projection=merged,
        fhir_profile=fhir_profile_by_field,
    )
    services_only = profile_api.compose_provider_profile(
        SYNTHETIC_NPI,
        state_projection=merged,
        fhir_profile=fhir_profile_by_field,
        requested_categories=["services"],
        page_category="services",
        page_limit=1,
        page_offset=0,
    )
    identity_only = profile_api.compose_provider_profile(
        SYNTHETIC_NPI,
        state_projection=merged,
        fhir_profile=fhir_profile_by_field,
        requested_categories=["identity"],
    )
    assert full_profile is not None and services_only is not None and identity_only is not None
    assert services_only["generation_id"] == full_profile["generation_id"] == identity_only["generation_id"]

    evidence = profile_api.compose_provider_profile_evidence(
        state_projection=merged,
        fhir_evidence=None,
        provider_profile=full_profile,
    )
    assert evidence is not None
    assert len(evidence["sources"]["cms-doctors-utilization"]["records"]) == 3

    filtered = profile_api.compose_source_filtered_profile(
        SYNTHETIC_NPI,
        2,
        state_projection=merged,
        fhir_profile=None,
    )
    assert filtered is not None
    assert filtered["categories"]["services"]["total"] == 3


def test_fhir_index_preserves_explicit_non_state_cms_provenance():
    """FHIR fact indexing must never relabel CMS utilization or order/referring items as state_regulator."""
    util_item_by_field = {
        "type": "cms_procedure_utilization",
        "value": {"procedure_category": "Skin biopsy", "count_display": "1-10"},
        "source_record_id": "cms-doctors-utilization:2026:abcd",
        "source_kinds": ["cms_doctors_utilization"],
    }
    order_item_by_field = {
        "type": "cms_order_and_referring_eligibility",
        "value": {"medicare_part_b": True},
        "source_record_id": "cms-order-referring:fact-1",
        "source_kinds": ["cms_order_referring"],
    }
    legacy_state_by_field = {
        "type": "service",
        "value": {"name": "Legacy State Service"},
        "source_record_id": "state-rec-1",
        "source_kinds": ["provider_directory_fhir"],
    }
    _existing_items_by_fhir_key({"items": [util_item_by_field, order_item_by_field, legacy_state_by_field]})
    assert util_item_by_field["source_kinds"] == ["cms_doctors_utilization"]
    assert order_item_by_field["source_kinds"] == ["cms_order_referring"]
    assert legacy_state_by_field["source_kinds"] == ["provider_directory_fhir", "state_regulator"]


def test_empty_utilization_rows_return_none():
    """Return None when a clinician has no CMS procedure utilization rows."""
    assert util_api.cms_utilization_projection(SYNTHETIC_NPI, []) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("sqlstate", ["42P01", "3F000", "42501"])
async def test_missing_or_denied_utilization_table_returns_none(monkeypatch, sqlstate):
    """Gracefully return None when pricing_cms_public_measure is absent or unreadable."""

    class _MissingSession:
        async def execute(self, statement, params=None):
            del params
            orig = type("PgError", (Exception,), {"sqlstate": sqlstate})()
            raise DBAPIError(str(statement), {}, orig)

    @asynccontextmanager
    async def transaction():
        yield _MissingSession()

    monkeypatch.setattr(util_api, "db", SimpleNamespace(transaction=transaction))
    assert await util_api.fetch_cms_utilization_projection(SYNTHETIC_NPI) is None


@pytest.mark.asyncio
async def test_unexpected_utilization_db_error_propagates(monkeypatch):
    """Do not swallow unexpected database errors during utilization reads."""

    class _ErrorSession:
        async def execute(self, statement, params=None):
            del params
            orig = type("PgError", (Exception,), {"sqlstate": "57014"})()
            raise DBAPIError(str(statement), {}, orig)

    @asynccontextmanager
    async def transaction():
        yield _ErrorSession()

    monkeypatch.setattr(util_api, "db", SimpleNamespace(transaction=transaction))
    with pytest.raises(DBAPIError):
        await util_api.fetch_cms_utilization_projection(SYNTHETIC_NPI)


@pytest.mark.asyncio
async def test_snapshot_pins_pricing_cms_public_measure_and_tolerates_42501():
    """Verify pricing_cms_public_measure is pinned in _PROFILE_TABLES and optional on 42501."""
    assert "pricing_cms_public_measure" in snapshot_api._PROFILE_TABLES

    class _LockSession:
        @asynccontextmanager
        async def begin_nested(self):
            yield

        async def execute(self, statement, params=None):
            del params
            if "pricing_cms_public_measure" in str(statement):
                orig = type("PgError", (Exception,), {"sqlstate": "42501"})()
                raise DBAPIError(str(statement), {}, orig)
            return SimpleNamespace(all=lambda: [])

    locked = await snapshot_api.lock_optional_reader_relations(
        _LockSession(),
        (("mrf", "provider_directory_profile"), ("mrf", "pricing_cms_public_measure")),
    )
    assert locked == {
        "mrf.provider_directory_profile": "mrf.provider_directory_profile",
        "mrf.pricing_cms_public_measure": False,
    }


@pytest.mark.asyncio
async def test_profile_endpoint_serves_cms_utilization_facts(monkeypatch):
    """Verify /api/v1/npi/id/<npi>/profile serves CMS utilization facts and evidence cleanly."""
    projection = profile_api.merge_state_profile_projection(
        SYNTHETIC_NPI,
        None,
        util_api.cms_utilization_projection(SYNTHETIC_NPI, _sample_utilization_rows()),
    )
    monkeypatch.setattr(npi_api, "fetch_provider_profile_projection", AsyncMock(return_value=projection))
    monkeypatch.setattr(npi_api, "_fetch_provider_directory_profile_map", AsyncMock(return_value={}))
    request = SimpleNamespace(args={"category": "services", "limit": "5", "include_evidence": "true"})
    handler: Any = npi_api.get_provider_profile
    response = await handler(request, str(SYNTHETIC_NPI))
    body = json.loads(response.body)
    assert response.status == 200
    assert body["provider_profile"]["categories"]["services"]["total"] == 3
    assert len(body["provider_profile_evidence"]["sources"]["cms-doctors-utilization"]["records"]) == 3


def test_utilization_runtime_schema_reads_pricing_cms_public_measure(monkeypatch):
    """Verify _runtime_schema reads PricingCmsPublicMeasure.__table__.schema instead of CMSDoctorEducation."""
    from db.models import PricingCmsPublicMeasure

    monkeypatch.setattr(PricingCmsPublicMeasure.__table__, "schema", "custom_util_schema")
    assert util_api._runtime_schema() == "custom_util_schema"
    monkeypatch.setattr(PricingCmsPublicMeasure.__table__, "schema", "invalid-schema!")
    with pytest.raises(RuntimeError, match="provider_profile_schema_invalid"):
        util_api._runtime_schema()


@pytest.mark.asyncio
async def test_read_cms_utilization_rows_binds_text_npi_and_int_limit():
    """Bind entity_id as str and limit as int to satisfy strict asyncpg parameter typing."""
    executed_queries: list[tuple[str, dict[str, Any]]] = []

    class _CaptureSession:
        async def execute(self, statement, params=None):
            executed_queries.append((str(statement), dict(params or {})))
            return SimpleNamespace(mappings=lambda: SimpleNamespace(all=lambda: []))

    rows = await util_api.read_cms_utilization_rows(_CaptureSession(), SYNTHETIC_NPI, "mrf")
    assert rows == []
    assert len(executed_queries) == 1
    sql_text, bound_by_name = executed_queries[0]
    assert "entity_id = :npi" in sql_text
    assert "CAST(:npi AS text)" not in sql_text
    assert isinstance(bound_by_name["npi"], str)
    assert bound_by_name["npi"] == str(SYNTHETIC_NPI)
    assert type(bound_by_name["limit"]) is int
    assert bound_by_name["limit"] == util_api.UTILIZATION_LIMIT
