# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Static contract coverage for the schema-only generation-finality revision."""

from __future__ import annotations

import importlib.util
import re
from pathlib import Path

import pytest
from alembic.config import Config
from alembic.script import ScriptDirectory

ROOT = Path(__file__).resolve().parents[1]
_SEALED_APPEND_UPGRADE_TAIL = (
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

MIGRATION_PATH = ROOT / "alembic" / "versions" / "20260917130000_custom_import_generation_finality.py"
PLANS_MIGRATION_PATH = ROOT / "alembic" / "versions" / "20261005020000_custom_import_sealed_append_plans.py"


def _migration():
    spec = importlib.util.spec_from_file_location("custom_import_finality_migration", MIGRATION_PATH)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _normalized(statements: list[str]) -> str:
    return "\n".join(" ".join(statement.split()) for statement in statements)


def test_finality_migration_is_schema_only_and_installs_fenced_seal_guards(monkeypatch):
    migration = _migration()
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "custom_import_finality_test")
    monkeypatch.delenv("DB_SCHEMA", raising=False)
    statements: list[str] = []
    monkeypatch.setattr(migration.op, "execute", statements.append)

    migration.upgrade()

    normalized = _normalized(statements)
    assert migration.down_revision == "20260914120000_npi_result_generation"
    assert "INSERT INTO" not in normalized
    assert "UPDATE custom_import" not in normalized
    assert "CREATE TABLE" in normalized
    assert "custom_import_generation_seal" in normalized
    assert "custom_import_no_change_seal" in normalized
    assert "producing_fence BIGINT" in normalized
    assert "producing_token_sha256 BYTEA" in normalized
    assert "custom_import_generation_producing_authority_check" in normalized
    assert "RENAME COLUMN generation_sha256 TO candidate_sha256" in normalized
    assert "DROP CONSTRAINT custom_import_generation_content_key" in normalized
    assert "DROP CONSTRAINT custom_import_generation_execution_key" in normalized
    assert "custom_import_generation_execution_fence_key" in normalized
    assert "NOT VALID" in normalized
    assert "custom_import_current_generation_seal_fkey" in normalized
    assert "custom_import_publication_event_to_seal_fkey" in normalized
    assert "custom_import_no_change_seal_base_finality_fkey" in normalized
    assert "custom_import_publication_event_pointer_version_key" in normalized
    assert "custom_import_publication_event_no_change_execution_key" in normalized
    assert "WHERE finality_contract = 'custom-import-finality/v1'" in normalized
    assert "ADD COLUMN rejection_id BIGINT GENERATED BY DEFAULT AS IDENTITY" in normalized
    assert "custom_import_generation_seal_duplicate_child_key" in normalized
    assert "GROUP BY child.family_revision_id, child.collection_slot, child_revision.child_key_sha256" in normalized
    assert "current_setting('transaction_isolation') <> 'read committed'" in normalized
    assert "clock_timestamp()" in normalized
    assert "FOR UPDATE" in normalized
    assert normalized.count("SECURITY DEFINER") == 6
    assert normalized.count("SET search_path = pg_catalog") == 6
    assert normalized.count("REVOKE ALL ON FUNCTION") == 6
    for table_name in migration._APPEND_GUARD_TABLES:
        assert f'BEFORE INSERT ON "custom_import_finality_test"."{table_name}"' in normalized
    for table_name in migration._DATASET_FIRST_INSERT_TABLES:
        assert f'BEFORE INSERT ON "custom_import_finality_test"."{table_name}"' in normalized
    assert "custom_import_generation_seal_immutable_row_guard" in normalized
    assert "custom_import_no_change_seal_immutable_row_guard" in normalized


def test_finality_downgrade_removes_references_before_finality_tables(monkeypatch):
    migration = _migration()
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "custom_import_finality_test")
    monkeypatch.delenv("DB_SCHEMA", raising=False)
    statements: list[str] = []
    monkeypatch.setattr(migration.op, "execute", statements.append)

    migration.downgrade()

    normalized = _normalized(statements)
    guard = normalized.index("custom_import_generation_finality_downgrade_blocked")
    first_drop = normalized.index("DROP TRIGGER IF EXISTS")
    current_fk = normalized.index("DROP CONSTRAINT IF EXISTS custom_import_current_generation_seal_fkey")
    event_fk = normalized.index("DROP CONSTRAINT IF EXISTS custom_import_publication_event_to_seal_fkey")
    no_change_table = normalized.index(
        'DROP TABLE IF EXISTS "custom_import_finality_test"."custom_import_no_change_seal"'
    )
    generation_table = normalized.index(
        'DROP TABLE IF EXISTS "custom_import_finality_test"."custom_import_generation_seal"'
    )
    assert guard < first_drop < current_fk < generation_table
    assert event_fk < generation_table
    assert no_change_table < generation_table
    assert "producing_fence IS NOT NULL OR producing_token_sha256 IS NOT NULL" in normalized
    assert "DROP CONSTRAINT IF EXISTS custom_import_generation_seal_reference_key" in normalized
    assert "DROP CONSTRAINT IF EXISTS custom_import_generation_execution_fence_key" in normalized
    assert "RENAME COLUMN candidate_sha256 TO generation_sha256" in normalized
    assert "LOCK TABLE" in normalized
    assert "IN SHARE ROW EXCLUSIVE MODE" in normalized
    assert "DROP COLUMN IF EXISTS rejection_id" in normalized
    assert "code ~ '^[a-z][a-z0-9_]{0,62}$'" in normalized
    assert "{{0,62}}" not in normalized


def _plans_migration():
    spec = importlib.util.spec_from_file_location("custom_import_sealed_append_plans", PLANS_MIGRATION_PATH)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _append_body():
    legacy = _migration()
    return legacy._with_read_committed_guard(legacy._APPEND_GUARD_FUNCTION_BODY)


@pytest.mark.parametrize("operation", ("upgrade", "downgrade"))
def test_sealed_append_plans_replace_only_an_existing_function(monkeypatch, operation):
    migration = _plans_migration()
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "synthetic_append")
    monkeypatch.delenv("DB_SCHEMA", raising=False)
    statements = []
    monkeypatch.setattr(migration.op, "execute", statements.append)
    getattr(migration, operation)()

    assert migration.revision == "20261005020000_custom_import_sealed_append_plans"
    assert migration.down_revision == "20261001110000_profile_initial_publication"
    assert len(statements) == 2
    assert statements[0].startswith("DO $function$")
    assert "pg_catalog.to_regprocedure" in statements[0]
    assert "custom_import_sealed_append_function_missing" in statements[0]
    assert 'E\'"synthetic_append"."guard_custom_import_sealed_append"()\'' in statements[0]
    assert (
        statements[1]
        .lstrip()
        .startswith('CREATE OR REPLACE FUNCTION "synthetic_append"."guard_custom_import_sealed_append"()')
    )
    for declaration in ("RETURNS trigger", "LANGUAGE plpgsql", "SECURITY DEFINER", "SET search_path = pg_catalog"):
        assert statements[1].count(declaration) == 1
    for forbidden in ("DROP ", "GRANT ", "REVOKE ", "CREATE TABLE", "CREATE TRIGGER", "ALTER TABLE", "CREATE INDEX"):
        assert forbidden not in "\n".join(statements)
    if operation == "downgrade":
        original = _migration()._append_guard_function_sql("synthetic_append")
        assert statements[1] == original.replace("CREATE FUNCTION", "CREATE OR REPLACE FUNCTION", 1)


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


def _assert_finality_migration_chain(script):
    """Keep the exact accepted migration head and predecessor assertions."""
    from tests.test_company_registry_group_assertion_migration import _assert_source_inventory_migration_head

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


def test_sealed_append_plans_extend_the_single_installed_migration_head():
    config = Config(str(ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(ROOT / "alembic"))
    script = ScriptDirectory.from_config(config)
    revision = _plans_migration().revision
    _assert_finality_migration_chain(script)
    assert tuple(
        step.revision.revision for step in script._upgrade_revs("head", "20261001110000_profile_initial_publication")
    ) == (revision, *_SEALED_APPEND_UPGRADE_TAIL)


def test_sealed_append_plans_preserve_query_order_bindings_and_exact_dynamic_fallback():
    migration = _plans_migration()
    body = _append_body()
    static = migration._static_body(body)
    matches = list(migration._EXECUTE.finditer(body))
    assert len(matches) == 27
    restored = static
    for match in matches:
        query = "".join(re.findall(r"'([^']*)'", match["strings"]))
        bindings = [binding.strip() for binding in match["using"].split(",")]
        receivers = ", ".join(receiver.strip() for receiver in match["into"].split(","))
        query = re.sub(r"\$(\d+)", lambda placeholder: f"({bindings[int(placeholder[1]) - 1]})", query)
        query = query.replace("%I", migration._STATIC_SCHEMA)
        if query.startswith("SELECT EXISTS ("):
            query += f" INTO {receivers}"
        else:
            query = query.replace(" FROM ", f" INTO {receivers} FROM ", 1)
        assert query + ";" in restored
        restored = restored.replace(query + ";", match[0], 1)
    assert restored == body
    assert static.count("FOR UPDATE") == 3
    assert static.count("clock_timestamp()") == 1
    assert (
        static.index("INTO locked_dataset_id")
        < static.index("INTO authority_state")
        < static.index("INTO authority_expires_at")
    )
    assert static.index("INTO authority_expires_at") < static.index("authority_expires_at <= clock_timestamp()")
    planned = migration._planned_body(_migration(), body, "synthetic_append")
    original_statements = body.split("    BEGIN\n", 1)[1].removesuffix("    END;\n")
    assert "        ELSE\n" + original_statements + "        END IF;\n" in planned
    assert planned.count(_migration()._read_committed_guard()) == 2


@pytest.mark.parametrize("schema", ("mrf", 'synthetic"quoted', "synthetic'$1\\$function$__SEALED_APPEND_SCHEMA__"))
def test_sealed_append_plans_quote_schema_only_after_rewriting(schema):
    migration = _plans_migration()
    legacy = _migration()
    body = migration._planned_body(legacy, _append_body(), schema)
    literal = "E'" + schema.replace("\\", "\\\\").replace("'", "''") + "'"
    assert f"IF TG_TABLE_SCHEMA = {literal} THEN\n" in body
    assert f"FROM {legacy._quote(schema)}.custom_import_dataset WHERE dataset_id = (NEW.dataset_id) FOR UPDATE;" in body
    definition = migration._definition(legacy._qualified(schema, migration._FUNCTION_NAME), body)
    delimiter = migration._delimiter(body)
    assert delimiter not in body
    assert f"    AS {delimiter}\n    {body}\n    {delimiter}" in definition
    if "$function$" in schema:
        assert delimiter != "$function$"
    guard = migration._existing_function_guard(legacy._qualified(schema, migration._FUNCTION_NAME))
    assert guard.startswith("DO " + migration._delimiter(guard.split("\n", 1)[1].rsplit("\n", 1)[0]))


@pytest.mark.parametrize(
    ("old", "new"),
    (
        ("TG_TABLE_SCHEMA", "TG_TABLE_NAME"),
        ("%I.custom_import_dataset", "%L.custom_import_dataset"),
        ("NEW.dataset_id", "NEW.dataset_id + 1"),
        ("WHERE dataset_id = $1 FOR UPDATE", "WHERE dataset_id = $9 FOR UPDATE"),
        ("RETURN NEW;", "IF FOUND THEN RETURN NEW; END IF;"),
        ("RETURN NEW;", "GET DIAGNOSTICS locked_dataset_id = ROW_COUNT; RETURN NEW;"),
        ("clock_timestamp()", "now()"),
    ),
)
def test_sealed_append_plans_reject_unrecognized_source_shapes(old, new):
    migration = _plans_migration()
    with pytest.raises(RuntimeError, match="source differs"):
        migration._static_body(_append_body().replace(old, new, 1))


@pytest.mark.parametrize("operation", ("upgrade", "downgrade"))
def test_sealed_append_plans_reject_historical_source_drift_before_ddl(monkeypatch, operation):
    migration = _plans_migration()
    original_read = Path.read_bytes
    statements = []
    monkeypatch.setattr(migration.op, "execute", statements.append)
    monkeypatch.setattr(
        Path, "read_bytes", lambda path: original_read(path) + (b"\n" if path == MIGRATION_PATH else b"")
    )
    with pytest.raises(RuntimeError, match="source differs"):
        getattr(migration, operation)()
    assert statements == []
