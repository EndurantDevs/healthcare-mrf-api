# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from alembic.config import Config
from alembic.script import ScriptDirectory

from process import npi_result_archive as archive
from process import npi_result_generation as generation
from tests.test_company_registry_group_assertion_migration import _assert_source_inventory_migration_head

_HOSPITAL_UPGRADE_REVISIONS = (
    "20260914100000_entity_address_result_generation",
    "20260914110000_reference_family_result_generation",
    "20260914120000_npi_result_generation",
    "20260917130000_custom_import_generation_finality",
    "20260917120000_entity_address_service_network",
    "20260914130000_mrf_result_generation",
    "20260920100000_cms_doctors_result_generation",
    "20260920110000_tiger_result_generation",
    "20260920120000_mrf_address_result_generation",
    "20260920130000_geo_result_generation",
    "20260920140000_pharmacy_economics_result_generation",
    "20260920150000_terminology_result_generation",
    "20260920160000_geo_census_result_generation",
    "20260920170000_mrf_publication_receipt",
    "20260921000000_provider_quality_result_generation",
    "20260922000000_custom_import_durable_parquet_capture",
    "20260922010000_source_profile_archive_pins",
    "20260923000000_facility_address_contribution",
    "20260923010000_code_sets_result_generation",
    "20260923021000_ms_drg_result_generation",
    "20260922010000_custom_import_execution_request_identity",
    "20260923030000_custom_import_source_binding",
    "20260929000000_cms_doctor_group_site",
    "20260929010000_provider_directory_entity_identity",
    "20260929020000_provider_directory_insurance_network_identity",
    "20260929030000_provider_directory_mrf_payer_binding",
    "20260930010000_provider_directory_resource_identity",
    "20260930020000_cms_npd_serving_coverage",
    "20260930030000_custom_import_registration_authority",
    "20260930030000_cms_npd_stale_candidate",
    "20260930040000_cms_npd_resource_witness",
    "20260930050000_cms_npd_relationship",
    "20260930060000_cms_doctors_site_binding",
    "20260930070000_provider_directory_entity_redirect",
    "20260930080000_cms_npd_coverage_version",
    "20260930090000_cms_npd_candidate_coverage",
    "20260930100000_cms_npd_serving_receipt",
    "20260930110000_cms_npd_nonprofile_capacity",
    "20260930120000_cms_native_input_revision",
    "20260930130000_cms_doctors_prepared_seal",
    "20260930140000_cms_capacity_preflight_receipt",
    "20260929040000_reference_source_generation_guard",
    "20261002000000_custom_import_segmented_capture",
    "20261002010000_custom_import_bounded_build",
    "20261002020000_custom_import_processing_policy",
    "20261002030000_custom_import_identical_children",
    "20261002040000_custom_import_child_memberships",
    "20261003000000_address_alias_generation_guard",
    "20261004000000_geo_assurance_dependency_bindings",
    "20261001100000_profile_failed_cleanup_claim",
    "20261001110000_profile_initial_publication",
    "20261005020000_custom_import_sealed_append_plans",
    "20261005030000_source_profile_statement_pins",
    "20261005100000_rooted_graph_set_validation",
    "20261005110000_ptg_set_validation",
    "20261005120000_practitioner_set_validation",
    "20261005130000_provider_dataset_candidates",
    "20261005030000_custom_import_snapshot_storage",
    "20261005040000_custom_import_bulk_snapshot_writers",
    "20261005050000_custom_import_legacy_snapshot_writers",
    "20261005060000_custom_import_snapshot_finality",
    "20261005070000_custom_import_materialization_storage",
    "20261005080000_custom_import_writer_cutover",
    "20261007000000_custom_import_rejection_anti_joins",
    "20261006010000_nucc_reference_result_generation",
    "20261009000000_custom_import_child_presence_decode",
    "20261010000000_custom_import_admission_indexes",
    "20261010010000_custom_import_materialization_contract",
    "20261007010000_managed_network_registry",
    "20261007020000_registry_revision_history",
    "20261007030000_network_serving_control",
    "20261007040000_registry_source_evidence",
    "20261007050000_canonical_address_network_ids",
    "20261007060000_registry_approved_selection",
    "20261007070000_registry_company_links",
    "20261007080000_manual_directory_registry",
    "20261007090000_network_membership_drafts",
    "20261007100000_registry_publication_requests",
    "20261007110000_registry_site_bindings",
    "20261007120000_company_network_assertions",
    "20261007130000_registry_network_bindings",
    "20261007140000_registry_source_recipes",
    "20261007150000_provider_directory_content_cursor_index",
    "20261009010000_registry_ptg_producer_scope",
    "20261009020000_company_registry_assertions",
    "20261009030000_network_catalog_evidence",
    "20261009040000_registry_ptg_published_plan_scope",
    "20261010010000_registry_ptg_office_approval",
    "20261010020000_registry_ptg_office_retention",
    "20261010030000_registry_source_admission_receipt",
    "20261011010000_company_registry_group_assertions",
    "20261012010000_company_registry_name_origin",
    "20261013010000_registry_custom_history_events",
    "20261015020000_custom_import_query_projections",
    "20261016070000_registry_allowed_plan_scope",
    "20261017010000_registry_cms_source_notifications",
    "20261017210000_provider_directory_readiness_indexes",
    "20261017010000_custom_import_raw_objects",
    "20261019010000_custom_import_build_continuation",
    "20261020150000_custom_import_staged_verification",
    "20261020180000_custom_import_verification_arms",
    "20261020190000_custom_import_verification_root_ranges",
    "20261020200000_custom_import_manual_acceptance",
    "20261021110000_ptg_membership_import_idempotency",
    "20261015010000_plan_release_binding_cohorts",
    "20261015015000_generic_source_candidates",
    "20261016010000_cms_registry_source_pair_slot",
    "20261016030000_cms_source_guard_argument_types",
    "20261016040000_source_validator_argument_types",
    "20261016050000_acquisition_validator_argument_types",
    "20261016060000_uhc_official_cohort_snapshots",
    "20261017020000_source_registry_snapshot_join",
    "20261017030000_registry_ptg_office_recipe_selection",
    "20261017040000_nppes_evidence_candidates",
    "20261018011000_network_candidate_custody",
    "20261018040000_registry_aca_source_notifications",
    "20261019010000_registry_raw_object_join",
    "20261019020000_registry_continuation_join",
    "20261019030000_provider_directory_role_schema",
    "20261019130000_cms_archive_transaction_guard",
    "20261019140000_plan_pricing_attribution_idempotency",
    "20261019150000_registry_source_check_idempotency",
    "20261020160000_registry_staged_verification_join",
    "20261020210000_registry_manual_acceptance_join",
    "20261022110000_ptg_checker_execution",
    "20261022120000_provider_directory_first_retirement",
    "20261023110000_code_pricing_import_idempotency",
    "20261023100000_provider_directory_retirement_parent_updates",
    "20261023220000_merge_directory_pricing_controls",
    "20261025010000_company_affiliation_states",
    "20261024050000_provider_directory_first_retirement_owner_lineage",
    "20261023100000_provider_directory_serving_recovery",
    "20261025020000_company_affiliation_join",
    "20261028010000_registry_fhir_catalog",
    "20261028020000_registry_membership_refresh",
    "20261029010000_registry_source_inventory",
    "20261102010000_custom_import_snapshot_retirement",
    "20261102030000_custom_import_build_scratch",
    "20261102040000_custom_import_post_seal_audit",
    "20261104010000_custom_import_unlogged_landing",
    "20261107010000_custom_import_child_reference_aggregate",
    "20261108010000_custom_import_family_child_reference_aggregate",
    "20261111010000_code_sets_publication_idempotency",
    "20261113010000_address_canonical_space_normalization",
    "20261115010000_ms_drg_companion_tables",
    "20261114010000_custom_import_snapshot_names",
    "20261114020000_custom_import_snapshot_metadata",
    "20261114130000_named_preparation_catalog",
    "20261114160000_npi_named_generation",
    "20261114170000_source_profile_named_attachment",
    "20261114180000_reference_family_named_generation",
    "20261114190000_cms_native_input_named_revision",
    "20261115100000_prescription_rollup_named_fingerprint",
    "20261115110000_network_retained_read_grant_ledger",
    "20261115120000_named_output_recovery_document",
    "20261116090000_profile_capacity_logical_names",
    "20261119090000_cms_npd_typed_release",
    "20261119230000_clinical_code_catalog_page_index",
    "20261121050000_custom_import_rooted_text",
    "20261123182000_custom_import_root_boolean_index",
    "20261104020000_custom_import_family_blocks",
    "20261126120000_stored_id_lookups_by_name",
    "20261127120000_retire_reviewed_subset_source_guards",
    "20261203230000_serving_lookup_indexes",
    "20261207150000_address_payer_corroboration_columns",
    "20261208120000_replay_address_canon_v5_functions",
    "20261209140000_plain_serving_zip5_npi_index",
    "20261209173000_refresh_serving_zip5_visibility",
    "20261210010000_serving_read_path_concurrent_indexes",
    "20261210013000_ptg_v4_pack_only_finalizer_targets",
    "20261210020000_ptg_code_dict_and_storage_external",
    "20261210030000_pricing_membership_bound",
    "20261210040000_catalog_writer_generation",
    "20261211090000_replay_address_canon_v6_functions",
    "20261210220000_pricing_factor_graph",
    "20261213010000_address_corroboration_v8_calibration",
    "20261213020000_replay_address_canon_v7_and_evidence_alias_rules",
    "20261213030000_preserve_compound_suite_display",
    "20261214010000_platform_coverage_summary",
    "20261214140000_provider_directory_address_overlay_member_ids",
    "20261215010000_grant_ptg_code_dict_privileges",
    "20261215120000_replay_address_canon_v7_compound_units",
    "20261216120000_replay_address_canon_v8_subpremise_cleanup",
    "20261216190000_hospital_price_v3_0_label",
    "20261216220000_restore_ptg_code_uniqueness_and_graph_lookup",
    "20261216230000_provider_quality_v3_inputs",
    "20261217120000_provider_quality_v31_calibration_and_partial_idx",
    "20261217130000_hospital_pricing_analytics_summary",
    "20261217120000_replay_address_canon_v9_and_evidence_match_v2",
    "20261217150000_cms_care_compare_ratings_and_outcomes",
    "20261218010000_plan_cost_efficiency_generation",
    "20261219020000_provider_quality_v41_qpp_org_and_cost_targets",
    "20261219120000_provider_quality_v50_episodes_and_affiliations",
    "20261220030000_grant_address_alias_artifact_state_reader",
    "20261222180000_grant_terminology_and_places_reader",
    "20261224010000_custom_import_edition_copy",
    "20261226120000_fhir_formulary_named_edition_pointer",
    "20261230120000_ptg2_v4_shared_lifecycle_lock",
    "20261231010000_custom_client_networks",
    "20261231020000_address_corroboration_v14_captive",
    "20261231030000_telehealth_only_location_modality",
)
_SERVICE_NETWORK_UPGRADE_REVISIONS = (
    "20260914100000_entity_address_result_generation",
    "20260914110000_reference_family_result_generation",
    *_HOSPITAL_UPGRADE_REVISIONS[5:],
)


def _assert_custom_import_manual_acceptance_lineage(script):
    """Preserve the joined custom-import verification and acceptance ancestry."""
    assert script.get_revision("20261020210000_registry_manual_acceptance_join").down_revision == (
        "20261020160000_registry_staged_verification_join",
        "20261021110000_ptg_membership_import_idempotency",
    )
    assert script.get_revision("20261021110000_ptg_membership_import_idempotency").down_revision == (
        "20261020200000_custom_import_manual_acceptance"
    )
    assert script.get_revision("20261020200000_custom_import_manual_acceptance").down_revision == (
        "20261020190000_custom_import_verification_root_ranges"
    )
    assert script.get_revision("20261020190000_custom_import_verification_root_ranges").down_revision == (
        "20261020180000_custom_import_verification_arms"
    )
    assert script.get_revision("20261020180000_custom_import_verification_arms").down_revision == (
        "20261020150000_custom_import_staged_verification"
    )
    assert script.get_revision("20261020150000_custom_import_staged_verification").down_revision == (
        "20261019010000_custom_import_build_continuation"
    )
    assert script.get_revision("20261019010000_custom_import_build_continuation").down_revision == (
        "20261017010000_custom_import_raw_objects"
    )
    assert script.get_revision("20261017010000_custom_import_raw_objects").down_revision == (
        "20261017210000_provider_directory_readiness_indexes"
    )
    assert script.get_revision("20261017210000_provider_directory_readiness_indexes").down_revision == (
        "20261015020000_custom_import_query_projections"
    )


def _assert_legacy_capture_lineage(script):
    """Preserve the reference and capture ancestors beneath the registry chain."""
    assert script.get_revision("20261006010000_nucc_reference_result_generation").down_revision == (
        "20261007000000_custom_import_rejection_anti_joins"
    )
    assert script.get_revision("20261009000000_custom_import_child_presence_decode").down_revision == (
        "20261006010000_nucc_reference_result_generation"
    )
    assert script.get_revision("20261010000000_custom_import_admission_indexes").down_revision == (
        "20261009000000_custom_import_child_presence_decode"
    )
    assert script.get_revision("20261007010000_managed_network_registry").down_revision == (
        "20261010010000_custom_import_materialization_contract"
    )


def _assert_current_registry_head(script: ScriptDirectory) -> None:
    """Require one registry head after the unchanged published custom-import chain."""
    _assert_source_inventory_migration_head(script)
    _assert_custom_import_manual_acceptance_lineage(script)
    assert (
        script.get_revision("20261019030000_provider_directory_role_schema").down_revision
        == "20261019020000_registry_continuation_join"
    )
    assert script.get_revision("20261019020000_registry_continuation_join").down_revision == (
        "20261019010000_registry_raw_object_join",
        "20261019010000_custom_import_build_continuation",
    )
    assert script.get_revision("20261019010000_custom_import_build_continuation").down_revision == (
        "20261017010000_custom_import_raw_objects"
    )
    assert script.get_revision("20261017020000_source_registry_snapshot_join").down_revision == (
        "20261016060000_uhc_official_cohort_snapshots",
        "20261017010000_registry_cms_source_notifications",
    )
    assert script.get_revision("20261017010000_registry_cms_source_notifications").down_revision == (
        "20261016070000_registry_allowed_plan_scope"
    )
    assert script.get_revision("20261016070000_registry_allowed_plan_scope").down_revision == (
        "20261015020000_custom_import_query_projections"
    )
    assert script.get_revision("20261016060000_uhc_official_cohort_snapshots").down_revision == (
        "20261016050000_acquisition_validator_argument_types"
    )
    assert script.get_revision("20261015010000_plan_release_binding_cohorts").down_revision == (
        "20261015020000_custom_import_query_projections"
    )
    assert script.get_revision("20261015020000_custom_import_query_projections").down_revision == (
        "20261013010000_registry_custom_history_events"
    )
    assert script.get_revision("20261010010000_custom_import_materialization_contract").down_revision == (
        "20261010000000_custom_import_admission_indexes"
    )
    assert script.get_revision("20261010030000_registry_source_admission_receipt").down_revision == (
        "20261010020000_registry_ptg_office_retention"
    )
    assert script.get_revision("20261010020000_registry_ptg_office_retention").down_revision == (
        "20261010010000_registry_ptg_office_approval"
    )
    assert script.get_revision("20261010010000_registry_ptg_office_approval").down_revision == (
        "20261009040000_registry_ptg_published_plan_scope"
    )
    assert script.get_revision("20261009040000_registry_ptg_published_plan_scope").down_revision == (
        "20261009030000_network_catalog_evidence"
    )
    _assert_legacy_capture_lineage(script)


def test_npi_migration_appends_to_the_deployed_hospital_head() -> None:
    """The archive migrations retain one ordered head from deployed schemas."""

    script = ScriptDirectory.from_config(Config("alembic.ini"))
    hospital_revision = "20260917100000_hospital_price_csv_v3_label"
    npi_revision = "20260914120000_npi_result_generation"
    finality_revision = "20260917130000_custom_import_generation_finality"
    service_network_revision = "20260917120000_entity_address_service_network"
    entity_address_revision = "20260914100000_entity_address_result_generation"
    reference_revision = "20260914110000_reference_family_result_generation"
    mrf_revision = "20260914130000_mrf_result_generation"
    cms_revision = "20260920100000_cms_doctors_result_generation"
    tiger_revision = "20260920110000_tiger_result_generation"
    mrf_address_revision = "20260920120000_mrf_address_result_generation"
    geo_revision = "20260920130000_geo_result_generation"
    receipt_revision = "20260920170000_mrf_publication_receipt"
    provider_quality_revision = "20260921000000_provider_quality_result_generation"
    durable_capture_revision = "20260922000000_custom_import_durable_parquet_capture"
    source_profile_revision = "20260922010000_source_profile_archive_pins"
    facility_revision = "20260923000000_facility_address_contribution"
    code_sets_revision = "20260923010000_code_sets_result_generation"
    ms_drg_revision = "20260923021000_ms_drg_result_generation"
    request_identity_revision = "20260922010000_custom_import_execution_request_identity"
    source_binding_revision = "20260923030000_custom_import_source_binding"
    doctors_revision = "20260929000000_cms_doctor_group_site"
    _assert_current_registry_head(script)
    assert script.get_revision("20260930080000_cms_npd_coverage_version").down_revision == (
        "20260930070000_provider_directory_entity_redirect"
    )
    assert (
        script.get_revision("20260929020000_provider_directory_insurance_network_identity").down_revision
        == "20260929010000_provider_directory_entity_identity"
    )
    assert script.get_revision("20260929010000_provider_directory_entity_identity").down_revision == doctors_revision
    assert script.get_revision(doctors_revision).down_revision == source_binding_revision
    assert script.get_revision(source_binding_revision).down_revision == request_identity_revision
    assert script.get_revision(request_identity_revision).down_revision == ms_drg_revision
    assert script.get_revision(ms_drg_revision).down_revision == code_sets_revision
    assert script.get_revision(code_sets_revision).down_revision == facility_revision
    assert script.get_revision(facility_revision).down_revision == source_profile_revision
    assert script.get_revision(source_profile_revision).down_revision == durable_capture_revision
    assert script.get_revision(durable_capture_revision).down_revision == provider_quality_revision
    assert script.get_revision(provider_quality_revision).down_revision == receipt_revision
    assert script.get_revision(receipt_revision).down_revision == "20260920160000_geo_census_result_generation"
    assert script.get_revision(geo_revision).down_revision == mrf_address_revision
    assert script.get_revision(mrf_address_revision).down_revision == tiger_revision
    assert script.get_revision(tiger_revision).down_revision == cms_revision
    assert script.get_revision(cms_revision).down_revision == mrf_revision
    assert script.get_revision(hospital_revision).down_revision == "20260914120000_custom_import_v1_schema"
    assert script.get_revision(npi_revision).down_revision == hospital_revision
    assert script.get_revision(finality_revision).down_revision == npi_revision
    assert script.get_revision(service_network_revision).down_revision == finality_revision
    assert script.get_revision(reference_revision).down_revision == entity_address_revision
    assert script.get_revision(mrf_revision).down_revision == (service_network_revision, reference_revision)
    assert tuple(step.revision.revision for step in script._upgrade_revs("head", hospital_revision)) == (
        _HOSPITAL_UPGRADE_REVISIONS
    )
    assert tuple(step.revision.revision for step in script._upgrade_revs("head", service_network_revision)) == (
        _SERVICE_NETWORK_UPGRADE_REVISIONS
    )


def test_profile_migrations_follow_custom_import_processing_policy() -> None:
    """The initial publication upgrade extends the prior migration head in order."""
    script = ScriptDirectory.from_config(Config("alembic.ini"))
    followup_index = _HOSPITAL_UPGRADE_REVISIONS.index("20261002030000_custom_import_identical_children")
    assert (
        tuple(
            step.revision.revision
            for step in script._upgrade_revs("head", "20261002020000_custom_import_processing_policy")
        )
        == _HOSPITAL_UPGRADE_REVISIONS[followup_index:]
    )


def _serving(lineage_id: str, revision: int) -> dict[str, object]:
    return {
        "origin_lineage_id": lineage_id,
        "origin_generation": revision,
        "published_at": "2026-09-14T12:00:00Z",
    }


def _authority_row(**overrides: object) -> dict[str, object]:
    authority_dict = {
        "singleton": True,
        "local_lineage_id": str(uuid4()),
        "local_generation": 4,
        "origin_lineage_id": None,
        "origin_generation": None,
        "published_at": None,
        "serving_schema": None,
        "serving_relation_names": None,
        "canonical_publication_ref": None,
        "canonical_publication_generation": None,
        "canonical_chain_ref": None,
        "canonical_import_date": None,
    }
    if "relation_oids" in overrides:
        old = overrides.pop("relation_oids")
        overrides.update(
            serving_schema="mrf" if old is not None else None,
            serving_relation_names=list(generation.RELATION_NAMES) if old is not None else None,
        )
    authority_dict.update(overrides)
    return authority_dict


def test_generation_authority_keeps_legacy_state_explicit() -> None:
    authority = generation.validate_npi_result_generation_authority(_authority_row())

    assert authority.local_generation == 4
    assert authority.serving_generation is None
    assert authority.relations is None
    assert authority.canonical_provenance is None


def test_generation_authority_accepts_complete_tracked_state() -> None:
    lineage_id = str(uuid4())
    authority_row = _authority_row(
        origin_lineage_id=lineage_id,
        origin_generation=3,
        published_at=datetime.datetime(2026, 9, 14, 12, tzinfo=datetime.UTC),
        relation_oids=[10, 11, 12, 13, 14, 15],
        canonical_publication_ref="nppub1_" + "a" * 43,
        canonical_publication_generation=2,
        canonical_chain_ref="penpc1_" + "b" * 43,
        canonical_import_date=datetime.date(2026, 9, 14),
    )
    authority = generation.validate_npi_result_generation_authority(authority_row)

    assert authority.serving_generation == generation.NpiServingGeneration(
        lineage_id,
        3,
        datetime.datetime(2026, 9, 14, 12, tzinfo=datetime.UTC),
    )
    assert authority.relations == tuple(("mrf", name) for name in generation.RELATION_NAMES)
    assert authority.canonical_provenance.publication_generation == 2
    assert authority.as_dict() == {
        "local_lineage_id": authority_row["local_lineage_id"],
        "local_generation": 4,
        "serving_generation": _serving(lineage_id, 3),
        "relations": [{"schema_name": "mrf", "relation_name": name} for name in generation.RELATION_NAMES],
        "canonical_provenance": {
            "publication_ref": "nppub1_" + "a" * 43,
            "publication_generation": 2,
            "chain_ref": "penpc1_" + "b" * 43,
            "import_date": "2026-09-14",
        },
    }


@pytest.mark.parametrize(
    "overrides",
    [
        {"origin_lineage_id": str(uuid4())},
        {
            "origin_lineage_id": str(uuid4()),
            "origin_generation": 1,
            "published_at": "2026-09-14T12:00:00Z",
            "serving_schema": "mrf",
            "serving_relation_names": ["npi"] * 6,
        },
        {
            "origin_lineage_id": str(uuid4()),
            "origin_generation": 1,
            "published_at": "2026-09-14T12:00:00Z",
            "serving_schema": "mrf",
            "serving_relation_names": [],
        },
        {"canonical_publication_ref": "nppub1_" + "a" * 43},
    ],
)
def test_generation_authority_rejects_partial_or_duplicate_state(overrides) -> None:
    with pytest.raises(RuntimeError, match="authority is invalid"):
        generation.validate_npi_result_generation_authority(_authority_row(**overrides))


def test_automatic_order_requires_strict_same_lineage_revision() -> None:
    lineage_id = str(uuid4())
    generation.require_npi_automatic_generation_order(
        _serving(lineage_id, 2),
        _serving(lineage_id, 1),
    )
    with pytest.raises(ValueError, match="unsupported"):
        generation.require_npi_automatic_generation_order(
            _serving(str(uuid4()), 3),
            _serving(lineage_id, 2),
        )
    with pytest.raises(ValueError, match="unsupported"):
        generation.require_npi_automatic_generation_order(
            _serving(lineage_id, 2),
            _serving(lineage_id, 2),
        )


def test_manifest_does_not_upgrade_legacy_capture_to_tracked() -> None:
    table_receipts = tuple(
        archive.NpiTableReceipt(model.__name__, table_name, "a" * 64, 0)
        for model, table_name in zip(archive._MODEL_TYPES, generation.RELATION_NAMES, strict=True)
    )
    manifest = archive.NpiResultManifest(
        table_receipts,
        {"release": "synthetic"},
        archive._source_metadata({"release": "synthetic"})[1],
        archive._schema_digest(table_receipts),
        "legacy-manual",
        None,
        None,
    )

    assert archive.validate_npi_result_manifest(manifest) == manifest
    modified = manifest.as_dict()
    modified["capture_authority"] = "tracked-generation"
    with pytest.raises(archive.NpiResultArchiveError, match="classification differs"):
        archive.validate_npi_result_manifest(modified)

    missing_field = manifest.as_dict()
    missing_field.pop("schema_sha256")
    with pytest.raises(archive.NpiResultArchiveError, match="manifest is invalid"):
        archive.validate_npi_result_manifest(missing_field)

    unrecognized_authority = manifest.as_dict()
    unrecognized_authority["capture_authority"] = "unrecognized"
    with pytest.raises(archive.NpiResultArchiveError, match="authority classification is invalid"):
        archive.validate_npi_result_manifest(unrecognized_authority)

    tampered_metadata_digest = manifest.as_dict()
    tampered_metadata_digest["source_metadata_sha256"] = "b" * 64
    with pytest.raises(archive.NpiResultArchiveError, match="manifest digest differs"):
        archive.validate_npi_result_manifest(tampered_metadata_digest)


def test_manifest_digest_accepts_metadata_at_the_source_size_boundary() -> None:
    """A source-accepted payload remains digestible as part of its larger manifest."""

    empty_payload_size = len(archive._canonical_json({"payload": ""}))
    metadata = {"payload": "x" * (archive._MAX_METADATA_BYTES - empty_payload_size)}
    assert len(archive._canonical_json(metadata)) == archive._MAX_METADATA_BYTES
    normalized_metadata, metadata_sha256 = archive._source_metadata(metadata)
    table_receipts = tuple(
        archive.NpiTableReceipt(model.__name__, table_name, "a" * 64, 0)
        for model, table_name in zip(archive._MODEL_TYPES, generation.RELATION_NAMES, strict=True)
    )
    manifest = archive.NpiResultManifest(
        table_receipts,
        normalized_metadata,
        metadata_sha256,
        archive._schema_digest(table_receipts),
        "legacy-manual",
        None,
        None,
    )

    validated = archive.validate_npi_result_manifest(manifest)

    assert len(archive._canonical_json(validated.as_dict())) > archive._MAX_METADATA_BYTES
    assert archive._manifest_digest(validated) == archive._manifest_digest(validated)
    metadata["payload"] += "x"
    with pytest.raises(archive.NpiResultArchiveError, match="metadata is too large"):
        archive._source_metadata(metadata)


@pytest.mark.parametrize(
    "value, message",
    [
        (
            {"origin_lineage_id": "not-a-uuid", "origin_generation": 1, "published_at": "2026-09-14T12:00:00Z"},
            "result generation lineage is invalid",
        ),
        (
            {"origin_lineage_id": str(uuid4()), "origin_generation": 0, "published_at": "2026-09-14T12:00:00Z"},
            "serving generation is invalid",
        ),
        (
            {"origin_lineage_id": str(uuid4()), "origin_generation": 1, "published_at": "not-a-timestamp"},
            "result generation time is invalid",
        ),
        (
            {"origin_lineage_id": str(uuid4()), "origin_generation": 1, "published_at": None},
            "result generation time is invalid",
        ),
        ({}, "serving generation is invalid"),
    ],
)
def test_serving_generation_rejects_nonportable_values(value, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        generation.validate_npi_serving_generation(value)


def test_canonical_provenance_round_trips_and_rejects_nonportable_values() -> None:
    provenance = generation.NpiCanonicalProvenance(
        "nppub1_" + "a" * 43,
        2,
        "penpc1_" + "b" * 43,
        datetime.date(2026, 9, 14),
    )
    assert generation.validate_npi_canonical_provenance(provenance) == provenance

    valid = provenance.as_dict()
    invalid_values = [
        {},
        {**valid, "import_date": "not-a-date"},
        {**valid, "publication_ref": "not-a-publication-reference"},
        {**valid, "publication_generation": generation._MAX_CANONICAL_GENERATION + 1},
    ]
    for value in invalid_values:
        with pytest.raises(ValueError, match="NPI canonical provenance is invalid"):
            generation.validate_npi_canonical_provenance(value)


@pytest.mark.parametrize(
    "overrides, message",
    [
        ({"singleton": False}, "authority is unavailable"),
        ({"local_generation": -1}, "local result generation is invalid"),
    ],
)
def test_generation_authority_rejects_invalid_singleton_and_local_counter(overrides, message: str) -> None:
    with pytest.raises(RuntimeError, match=message):
        generation.validate_npi_result_generation_authority(_authority_row(**overrides))


class _NpiResultRows:
    def __init__(self, rows) -> None:
        self._rows = rows

    def all(self):
        return self._rows


class _NpiResultRowsSession:
    def __init__(self, rows) -> None:
        self._rows = rows

    async def execute(self, _statement, _parameters=None):
        return _NpiResultRows(self._rows)


@pytest.mark.parametrize(
    "rows",
    [
        [(table_name, None) for table_name in generation.RELATION_NAMES],
        [("wrong_relation", 1)]
        + [(table_name, ordinal) for ordinal, table_name in enumerate(generation.RELATION_NAMES[1:], 2)],
    ],
)
async def test_current_relation_oids_fail_closed_for_malformed_catalog_rows(rows) -> None:
    with pytest.raises(RuntimeError, match="serving relations are unavailable"):
        await generation.current_npi_relation_oids(_NpiResultRowsSession(rows), schema_name="mrf")


async def test_capture_serving_generation_requires_current_relation_identity(monkeypatch) -> None:
    lineage_id = str(uuid4())
    authority = generation.validate_npi_result_generation_authority(
        _authority_row(
            origin_lineage_id=lineage_id,
            origin_generation=3,
            published_at="2026-09-14T12:00:00Z",
            relation_oids=[10, 11, 12, 13, 14, 15],
        )
    )

    async def read_authority(_session, *, schema_name: str):
        assert schema_name == "mrf"
        return authority

    async def matching_oids(_session, *, schema_name: str):
        assert schema_name == "mrf"
        return (10, 11, 12, 13, 14, 15)

    monkeypatch.setattr(generation, "read_npi_result_generation_authority", read_authority)
    monkeypatch.setattr(generation, "current_npi_relation_oids", matching_oids)
    assert await generation.capture_npi_serving_generation(object(), schema_name="mrf") == authority

    async def drifted_oids(_session, *, schema_name: str):
        assert schema_name == "mrf"
        return (10, 11, 12, 13, 14, 16)

    monkeypatch.setattr(generation, "current_npi_relation_oids", drifted_oids)
    assert await generation.capture_npi_serving_generation(object(), schema_name="mrf") == authority
    from dataclasses import replace

    monkeypatch.setattr(
        generation,
        "read_npi_result_generation_authority",
        AsyncMock(
            return_value=replace(authority, relations=tuple(("other", name) for name in generation.RELATION_NAMES))
        ),
    )
    with pytest.raises(RuntimeError, match="unavailable or drifted"):
        await generation.capture_npi_serving_generation(object(), schema_name="mrf")


async def test_stage_mutation_guards_reject_an_incomplete_family_before_ddl() -> None:
    with pytest.raises(ValueError, match="stage family is invalid"):
        await generation.install_npi_stage_mutation_guards(
            object(),
            schema_name="mrf",
            stage_tables=generation.RELATION_NAMES[:-1],
        )


class _TransactionalArchiveSession:
    def in_transaction(self) -> bool:
        return True


async def test_source_capture_requires_exactly_one_metadata_input() -> None:
    with pytest.raises(archive.NpiResultArchiveError, match="exactly one source metadata input"):
        await archive.capture_npi_source(
            _TransactionalArchiveSession(),
            schema_name="mrf",
            source_metadata=None,
        )


def test_cms_candidate_coverage_appends_to_serving_coverage():
    """Keep candidate sealing on the existing linear migration chain."""
    script = ScriptDirectory.from_config(Config("alembic.ini"))
    assert script.get_revision("20260930030000_cms_npd_stale_candidate").down_revision == (
        "20260930030000_custom_import_registration_authority"
    )
    assert script.get_revision("20260930090000_cms_npd_candidate_coverage").down_revision == (
        "20260930080000_cms_npd_coverage_version"
    )
    assert script.get_revision("20260930100000_cms_npd_serving_receipt").down_revision == (
        "20260930090000_cms_npd_candidate_coverage"
    )


@pytest.mark.parametrize("named", [False, True], ids=["legacy", "named"])
def test_logical_generation_projection_preserves_original_origin(named):
    row = _authority_row(
        origin_lineage_id="edfc559e-0067-43ed-b7fa-983fdb7077fe",
        origin_generation=3,
        published_at="2026-09-14T12:00:00Z",
        serving_schema="mrf",
        serving_relation_names=list(generation.RELATION_NAMES),
        canonical_publication_ref="nppub1_" + "a" * 43,
        canonical_publication_generation=2,
        canonical_chain_ref="penpc1_" + "b" * 43,
        canonical_import_date="2026-09-14",
    )
    if not named:
        row.pop("serving_schema")
        row.pop("serving_relation_names")
    authority = generation.validate_npi_result_generation_authority(row, declared_schema="mrf")
    assert authority.local_generation == row["local_generation"]
    assert authority.serving_generation.origin_lineage_id == row["origin_lineage_id"]
    assert authority.serving_generation.origin_generation == 3
    assert authority.relations == tuple(("mrf", name) for name in generation.RELATION_NAMES)
    assert authority.canonical_provenance.import_date == datetime.date(2026, 9, 14)
    assert "relation_oids" not in row


@pytest.mark.parametrize(
    "named_fields",
    [
        {"serving_schema": "mrf"},
        {"serving_relation_names": list(generation.RELATION_NAMES)},
        {"serving_schema": None, "serving_relation_names": list(generation.RELATION_NAMES)},
        {"serving_schema": "mrf", "serving_relation_names": []},
    ],
)
def test_logical_generation_never_reinterprets_partial_named_metadata(named_fields):
    row = _authority_row(
        origin_lineage_id="edfc559e-0067-43ed-b7fa-983fdb7077fe",
        origin_generation=3,
        published_at="2026-09-14T12:00:00Z",
    )
    row.pop("serving_schema")
    row.pop("serving_relation_names")
    row.update(named_fields)
    with pytest.raises(RuntimeError, match="authority is invalid"):
        generation.validate_npi_result_generation_authority(row, declared_schema="mrf")


@pytest.mark.parametrize(
    "columns", [(), ("serving_schema", "serving_relation_names"), ("serving_schema",), ("serving_relation_names",)]
)
async def test_reader_selects_only_complete_logical_metadata_edition(columns):
    """Protect edition selection with a native read and reject partial migrations."""
    session = SimpleNamespace(
        execute=AsyncMock(
            side_effect=[
                None,
                SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: list(columns))),
            ]
        )
    )
    if len(columns) == 1:
        with pytest.raises(RuntimeError, match="authority is invalid"):
            await generation._has_named_generation_columns(session, "mrf")
    else:
        assert await generation._has_named_generation_columns(session, "mrf") is bool(columns)
        projection = generation._state_projection("mrf", lock=False, named=bool(columns))
        assert ("serving_schema" in projection) is bool(columns)
        assert "to_jsonb" not in projection and "relation_oids" not in projection
    calls = session.execute.await_args_list
    assert str(calls[0].args[0]) == 'SELECT local_generation FROM "mrf"."npi_result_generation" WHERE FALSE'
    assert "pg_catalog.pg_attribute" in str(calls[1].args[0])
    assert calls[1].args[1] == {"relation": '"mrf"."npi_result_generation"'}
