# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Regression tests for modular entity-address SQL templates and builders."""

from __future__ import annotations

import importlib

import pytest

from process import addresses as address_sql
from process import provider_directory_cms_address as cms_address

entity_address_unified = importlib.import_module("process.entity_address_unified")


def test_entity_address_sql_templates_exist_and_validate_tokens() -> None:
    """All tracked entity_address SQL templates load cleanly and reject bad token maps."""
    paths = address_sql.entity_address_sql_template_paths()
    names = {path.name for path in paths}
    assert "entity_address_inference_update.sql" in names
    assert "entity_address_facility_candidates_insert.sql" in names
    assert "entity_address_source_npi_address.sql" in names
    assert len(paths) == 26

    with pytest.raises(RuntimeError, match="entity_address_sql_token_missing"):
        address_sql.render_entity_address_sql(
            "entity_address_inference_override_ctes.sql",
            {"DB_SCHEMA": "mrf", "NONEXISTENT_TOKEN": "bad"},
        )

    with pytest.raises(RuntimeError, match="entity_address_sql_tokens_unresolved"):
        address_sql.render_entity_address_sql(
            "entity_address_inference_hospital_nppes_ctes.sql",
            {"DB_SCHEMA": "mrf"},
        )


def test_inference_sql_toggles_all_optional_candidate_groups() -> None:
    """_inference_sql includes or stubs every conditional CTE group cleanly."""
    disabled_sql = entity_address_unified._inference_sql(
        "mrf",
        "entity_address_unified_stage",
        inference_options_by_name={},
    )
    assert "facility_anchor_npi_override AS o" not in disabled_sql
    assert "provider_enrollment_hospital AS h" not in disabled_sql
    assert "provider_enrollment_fqhc AS f" not in disabled_sql
    assert "npi_other_identifier AS oi" not in disabled_sql
    assert "NULL::bigint AS checksum" in disabled_sql
    assert "UPDATE mrf.entity_address_unified_stage AS t" in disabled_sql

    all_enabled_sql = entity_address_unified._inference_sql(
        "mrf",
        "entity_address_unified_stage",
        inference_options_by_name={
            "include_hospital_enrollment": True,
            "include_fqhc_enrollment": True,
            "include_facility_override": True,
            "include_npi_other_identifier": True,
            "include_name_fallback": True,
            "include_nppes_name_inference": True,
            "include_nppes_broad_inference": True,
        },
    )
    for expected_fragment in (
        "mrf.facility_anchor_npi_override AS o",
        "mrf.provider_enrollment_hospital AS h",
        "mrf.provider_enrollment_fqhc AS f",
        "mrf.npi_other_identifier AS oi",
        "to_jsonb(fa)->>'health_center_organization_address_line1'",
        "JOIN fqhc_npis AS fq",
        "FROM preselected_winners AS pw",
    ):
        assert expected_fragment in all_enabled_sql
        assert expected_fragment not in disabled_sql


def test_render_entity_address_sql_single_pass_preserves_token_shaped_literals(monkeypatch: pytest.MonkeyPatch) -> None:
    """Literal values containing {{TOKEN}} syntax are never re-expanded or flagged unresolved."""
    candidate_sql = entity_address_unified._facility_anchor_npi_candidate_sql(
        "mrf",
        "candidate_stage",
        "main_stage",
        source_run_id="run-{{CANDIDATE_LIMIT}}-{{UNKNOWN_TOKEN}}",
        candidate_options_by_name={},
    )
    assert "'run-{{CANDIDATE_LIMIT}}-{{UNKNOWN_TOKEN}}'" in candidate_sql

    selects = entity_address_unified._source_selects(
        "mrf",
        {"provider_directory_organization": True},
        provider_directory_run_id="x-{{ADDRESS_PREDICATE_SQL}}-{{FOO}}",
    )
    assert len(selects) == 1
    assert "'x-{{ADDRESS_PREDICATE_SQL}}-{{FOO}}'" in selects[0]

    monkeypatch.setattr(
        address_sql.sql_templates,
        "load_entity_address_sql_template",
        lambda _filename: "SELECT {{invalid_lower}} FROM dual",
    )
    with pytest.raises(RuntimeError, match="entity_address_sql_token_invalid"):
        address_sql.render_entity_address_sql("synthetic.sql", {})


def test_facility_candidate_sql_toggles_sources_and_shards() -> None:
    """_facility_anchor_npi_candidate_sql composes enabled sources and shard filters."""
    empty_sql = entity_address_unified._facility_anchor_npi_candidate_sql(
        "mrf",
        "candidate_stage",
        "main_stage",
        source_run_id="run-empty",
        candidate_options_by_name={},
    )
    assert "INSERT INTO mrf.candidate_stage" in empty_sql
    assert "WHERE FALSE" in empty_sql

    without_nucc_sql = entity_address_unified._facility_anchor_npi_candidate_sql(
        "mrf",
        "candidate_stage",
        "main_stage",
        source_run_id="run-no-nucc",
        candidate_options_by_name={
            "include_npi_address_key": True,
            "include_npi_taxonomy": True,
            "include_nucc_taxonomy": False,
        },
    )
    assert "hospital_nppes_address_key" in without_nucc_sql
    assert "fqhc_clinic_center_address_key" not in without_nucc_sql

    full_sql = entity_address_unified._facility_anchor_npi_candidate_sql(
        "mrf",
        "candidate_stage",
        "main_stage",
        source_run_id="run-full",
        candidate_options_by_name={
            "include_hospital_enrollment": True,
            "include_npi_other_identifier": True,
            "include_provider_additional_npi": True,
            "include_fqhc_enrollment": True,
            "include_npi_address_key": True,
            "include_npi_taxonomy": True,
            "include_nucc_taxonomy": True,
            "include_npi_registry": True,
            "include_facility_anchor": True,
        },
        candidate_shards=4,
        candidate_shard=1,
    )
    for expected_fragment in (
        "hospital_ccn_match",
        "hospital_nppes_other_identifier",
        "hospital_pecos_additional_npi",
        "fqhc_ccn_match",
        "hospital_nppes_address_key",
        "fqhc_clinic_center_address_key",
        "hospital_nppes_name_address",
        "fqhc_sibling_source_npi",
        "(((hashtext(t.location_key) % 4) + 4) % 4) = 1",
    ):
        assert expected_fragment in full_sql


def test_source_selects_covers_address_key_and_facility_ccn_variants() -> None:
    """_source_selects handles missing address_key columns and minimal/full facility options."""
    minimal_selects = entity_address_unified._source_selects(
        "mrf",
        {
            "npi_address": True,
            "npi_address.address_key": False,
            "facility_anchor": True,
            "facility_anchor.address_key": False,
            "provider_directory_practitioner": True,
            "provider_directory_practitioner_role": True,
            "provider_directory_location": True,
            "provider_directory_location.address_key": False,
        },
    )
    assert len(minimal_selects) == 3
    assert "NULL::uuid AS address_key" in minimal_selects[0]
    assert "facility_ccn_unique_npi" in minimal_selects[1]
    assert "provider_enrollment_hospital" not in minimal_selects[1]
    assert "NULL::uuid AS address_key" in minimal_selects[2]

    full_facility_selects = entity_address_unified._source_selects(
        "mrf",
        {
            "facility_anchor": True,
            "provider_enrollment_hospital": True,
            "provider_enrollment_fqhc": True,
            "provider_enrollment_ffs_additional_npi": True,
            "npi_taxonomy": True,
        },
    )
    assert len(full_facility_selects) == 1
    assert "facility_ccn_resolved_npi" in full_facility_selects[0]
    assert "hospital_pecos_cah_ccn_unique" in full_facility_selects[0]
    assert "fqhc_pecos_additional_npi_unique" in full_facility_selects[0]

    fqhc_no_additional_selects = entity_address_unified._source_selects(
        "mrf",
        {
            "facility_anchor": True,
            "provider_enrollment_hospital": True,
            "provider_enrollment_fqhc": True,
            "provider_enrollment_ffs_additional_npi": False,
        },
    )
    assert len(fqhc_no_additional_selects) == 1
    assert "fqhc_pecos_ccn_unique" in fqhc_no_additional_selects[0]
    assert "fqhc_pecos_additional_npi_unique" not in fqhc_no_additional_selects[0]


def test_cms_mapper_digest_binds_entity_address_sql_templates(monkeypatch: pytest.MonkeyPatch) -> None:
    """Modifying or removing extracted entity-address SQL templates affects the CMS mapper digest."""
    original_digest = cms_address._mapping_digest()
    target_template = address_sql.ENTITY_ADDRESS_SQL_DIR / "entity_address_inference_update.sql"
    original_read_bytes = cms_address.Path.read_bytes

    def mutated_read_bytes(path: cms_address.Path) -> bytes:
        raw_bytes = original_read_bytes(path)
        return raw_bytes + b"\n-- mutated template\n" if path == target_template else raw_bytes

    monkeypatch.setattr(cms_address.Path, "read_bytes", mutated_read_bytes)
    assert cms_address._mapping_digest() != original_digest

    monkeypatch.setattr(address_sql.sql_templates, "entity_address_sql_template_paths", lambda: ())
    with pytest.raises(RuntimeError, match="cms_address_mapper_source_unavailable"):
        cms_address._mapping_digest()
