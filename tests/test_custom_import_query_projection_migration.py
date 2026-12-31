# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Projection metadata is additive and preserves immutable historical seals."""

from pathlib import Path

from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateTable

from db.models.custom_import import CustomImportGenerationSeal
from db.models.custom_import_query_projection import CustomImportQueryProjection
from tests.custom_import_postgres_support import _migration


def migration():
    return _migration(
        Path(__file__).parents[1] / "alembic" / "versions" / "20261015020000_custom_import_query_projections.py",
        "query_projection_migration_test",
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


_NAMED_GENERATION_REVISIONS = (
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


def _assert_projection_upgrade_order(script, module):
    """Preserve the exact projection upgrade order through both joined histories."""
    assert [step.revision.revision for step in script._upgrade_revs("head", module.down_revision)] == [
        module.revision,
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
        *_NAMED_GENERATION_REVISIONS,
    ]


def test_projection_migration_extends_the_single_installed_head():
    """Keep projection metadata in the sole chain beneath registry admission."""
    root = Path(__file__).parents[1]
    config = Config(str(root / "alembic.ini"))
    config.set_main_option("script_location", str(root / "alembic"))
    script = ScriptDirectory.from_config(config)
    module = migration()
    assert module.down_revision == "20261013010000_registry_custom_history_events"
    assert script.get_heads() == ["20261231030000_telehealth_only_location_modality"]
    assert (
        script.get_revision("20261119090000_cms_npd_typed_release").down_revision
        == "20261116090000_profile_capacity_logical_names"
    )
    assert (
        script.get_revision("20261116090000_profile_capacity_logical_names").down_revision
        == "20261115120000_named_output_recovery_document"
    )
    assert (
        script.get_revision("20261115120000_named_output_recovery_document").down_revision
        == "20261115110000_network_retained_read_grant_ledger"
    )
    revisions = (
        "20261113010000_address_canonical_space_normalization",
        "20261115010000_ms_drg_companion_tables",
        "20261114010000_custom_import_snapshot_names",
        "20261114020000_custom_import_snapshot_metadata",
    )
    revisions += _NAMED_GENERATION_REVISIONS
    for parent, child in zip(revisions, revisions[1:]):
        assert script.get_revision(child).down_revision == parent
    assert script.get_revision("20261113010000_address_canonical_space_normalization").down_revision == (
        "20261111010000_code_sets_publication_idempotency"
    )
    assert script.get_revision("20261029010000_registry_source_inventory").down_revision == (
        "20261028020000_registry_membership_refresh"
    )
    assert script.get_revision("20261028020000_registry_membership_refresh").down_revision == (
        "20261028010000_registry_fhir_catalog"
    )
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
    assert script.get_revision("20261016070000_registry_allowed_plan_scope").down_revision == module.revision
    _assert_projection_upgrade_order(script, module)


def test_migration_creates_only_additive_native_metadata_in_the_selected_schema():
    module = migration()
    table = module._manifest_table("synthetic_control")
    sql = str(CreateTable(table).compile(dialect=postgresql.dialect()))
    assert "CREATE TABLE synthetic_control.custom_import_query_projection" in sql
    assert "REFERENCES synthetic_control.custom_import_generation" in sql
    assert "REFERENCES synthetic_control.custom_import_snapshot_family" in sql
    assert "mrf." not in sql
    source = Path(module.__file__).read_text()
    assert all(term not in source for term in ("CREATE FUNCTION", "CREATE TRIGGER", "UPDATE ", "SET ROLE"))
    assert not CustomImportQueryProjection.__runtime_schema_sync__


def test_historical_nullable_seal_fields_require_complete_projection_evidence():
    module = migration()
    seal = CustomImportGenerationSeal.__table__
    assert all(seal.c[name].nullable and seal.c[name].server_default is None for name in module._SEAL_COLUMNS)
    check = next(constraint for constraint in seal.constraints if constraint.name == module._CHECK)
    sql = str(check.sqltext)
    assert all(f"{name} IS NULL" in sql for name in module._SEAL_COLUMNS)
    assert all(f"{name} IS NOT NULL" in sql for name in module._SEAL_COLUMNS[1:])
    assert "query_projection_root_count >= 0" in sql and "query_projection_child_count >= 0" in sql
