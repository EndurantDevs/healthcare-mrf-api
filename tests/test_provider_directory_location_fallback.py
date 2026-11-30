# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for direct-location-first FHIR HealthcareService fallback SQL."""

from __future__ import annotations

import importlib

from process.provider_directory_address_overlay_components import address_overlay_component_select_sql
from process.provider_directory_location_fallback import unified_location_ref_sql

importer = importlib.import_module("process.provider_directory_fhir")


def test_full_overlay_insert_sql_guards_healthcare_service_fallback():
    sql = importer.provider_directory_address_overlay_insert_sql(
        "mrf",
        "provider_directory_address_overlay_stage_test",
        run_id="run_1",
        source_ids=["source_a"],
    )

    assert "jsonb_array_length(role.location_refs::jsonb) = 0" in sql
    assert "jsonb_array_length(affiliation.location_refs::jsonb) = 0" in sql


def test_component_select_sql_tracks_overridden_healthcare_service_table():
    context = importer._address_overlay_sql_context("mrf", None, None)
    context["healthcare_service_table"] = '"desired_overlay_provider_directory_healthcare_service"'
    context["component_scope"] = ""

    for component in ("practitioner_role", "organization_affiliation"):
        sql = address_overlay_component_select_sql(
            importer.ADDRESS_OVERLAY_COMPONENT_INSERT_TEMPLATES[component],
            context,
        )
        assert 'JOIN "desired_overlay_provider_directory_healthcare_service" AS healthcare_service' in sql
        assert 'JOIN "mrf"."provider_directory_healthcare_service" AS healthcare_service' not in sql


def test_unified_location_ref_sql_guards_healthcare_service_fallback():
    sql = unified_location_ref_sql("mrf", "role")

    assert "jsonb_array_length(role.location_refs::jsonb) = 0" in sql
    assert "JOIN mrf.provider_directory_healthcare_service AS healthcare_service" in sql
