# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Catalog and compact membership migrations have one ordered successor chain."""

from pathlib import Path

from alembic.script import ScriptDirectory

_COMBINED_MIGRATION_CHAIN = (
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


def test_catalog_membership_and_inventory_extend_the_existing_target_head():
    """Verify the combined migration chain ends at the single repository Alembic head."""
    scripts = ScriptDirectory(str(Path(__file__).resolve().parents[1] / "alembic"))
    assert scripts.get_heads() == [_COMBINED_MIGRATION_CHAIN[-1]]
    for predecessor, successor in zip(_COMBINED_MIGRATION_CHAIN, _COMBINED_MIGRATION_CHAIN[1:]):
        assert scripts.get_revision(successor).down_revision == predecessor
