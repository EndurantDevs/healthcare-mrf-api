# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Schema contract for bounded factorized plan-pricing projections."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest
from alembic.config import Config
from alembic.script import ScriptDirectory

from tests.provider_directory_profile_capacity_v2_migration_support import (
    load_capacity_v2_migration,
)

MIGRATION_PATH = (
    Path(__file__).resolve().parents[1] / "alembic/versions/20260828120000_plan_pricing_factorized_projection.py"
)


class _Recorder:
    def __init__(self) -> None:
        self.statements: list[str] = []

    def execute(self, statement: str) -> None:
        self.statements.append(" ".join(str(statement).split()))


def _migration(name: str):
    module_spec = importlib.util.spec_from_file_location(name, MIGRATION_PATH)
    assert module_spec is not None and module_spec.loader is not None
    migration = importlib.util.module_from_spec(module_spec)
    module_spec.loader.exec_module(migration)
    return migration


def test_factorized_migration_is_additive_bounded_and_authenticated(
    monkeypatch,
) -> None:
    migration = _migration("factorized_projection_upgrade")
    recorder = _Recorder()
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "factorized_test")
    monkeypatch.delenv("DB_SCHEMA", raising=False)
    monkeypatch.setattr(migration, "op", recorder)

    migration.upgrade()

    sql = " ".join(recorder.statements)
    assert migration.revision == ("20260828120000_plan_pricing_factorized_projection")
    assert migration.down_revision == ("20260829100000_activate_import_run_idempotency_scope")
    assert "plan_pricing_card_v2" in sql
    assert "plan_pricing_factorized_v3" in sql
    assert 'CREATE TABLE "factorized_test"."plan_pricing_provider_membership"' in sql
    assert 'CREATE TABLE "factorized_test"."plan_pricing_provider_cell"' in sql
    assert 'CREATE TABLE "factorized_test"."plan_pricing_rate_profile"' in sql
    assert 'CREATE TABLE "factorized_test"."plan_pricing_aggregate_pack"' in sql
    assert 'CREATE TABLE "factorized_test"."plan_pricing_prewarm_shape"' in sql
    assert "shape_rank BETWEEN 1 AND 768" in sql
    assert "payload_sha256 = pg_catalog.sha256(payload)" in sql
    assert "stored_byte_count BETWEEN 45 AND 558124" in sql
    assert "raw_byte_count = ( pg_catalog.get_byte(payload, 8)" in sql
    assert "content_digest IS NOT NULL" in sql
    assert "build_seconds IS NOT NULL" in sql
    assert "rate_profile_count IS NOT NULL" in sql
    assert "plan_pricing_rate_profile_cost_idx" in sql
    assert "plan_pricing_rates_strictly_increasing" in sql
    assert "rates[position] >= rates[position + 1]" in sql
    assert "array_ndims(negotiated_rates) = 1" in sql
    assert "array_lower(rate_multiplicities, 1) = 1" in sql
    assert "BEFORE INSERT OR UPDATE OR DELETE" in sql
    assert sql.count("BEFORE TRUNCATE ON") == 5
    assert sql.count('"plan_pricing_projection_truncate_guard"()') == 5
    assert "factorized plan-pricing projection receipt counts" in sql


def test_factorized_migration_rejects_conflicting_schema_environment(
    monkeypatch,
) -> None:
    migration = _migration("factorized_projection_schema_conflict")
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "factorized_test")
    monkeypatch.setenv("DB_SCHEMA", "different_schema")

    with pytest.raises(RuntimeError, match="must identify the same schema"):
        migration.upgrade()


def test_factorized_downgrade_refuses_immutable_v3_candidates(monkeypatch) -> None:
    migration = _migration("factorized_projection_downgrade")
    recorder = _Recorder()
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "factorized_test")
    monkeypatch.delenv("DB_SCHEMA", raising=False)
    monkeypatch.setattr(migration, "op", recorder)

    migration.downgrade()

    sql = " ".join(recorder.statements)
    assert "cannot downgrade while factorized pricing projections exist" in sql
    assert 'DROP TABLE "factorized_test"."plan_pricing_prewarm_shape"' in sql
    assert "DROP COLUMN provider_cell_count" in sql
    assert "DROP COLUMN provider_membership_count" in sql
    assert 'DROP TABLE "factorized_test"."plan_pricing_rate_profile"' in sql
    assert '"plan_pricing_rates_strictly_increasing"(numeric[])' in sql
    assert "CHECK (contract_version = 'plan_pricing_card_v2')" in sql


def _assert_current_registry_head(script):
    """Keep the complete catalog refresh and inventory revision chain explicit."""
    assert script.get_heads() == ["20261217120000_provider_quality_v31_calibration_and_partial_idx"]
    assert (
        script.get_revision("20261116090000_profile_capacity_logical_names").down_revision
        == "20261115120000_named_output_recovery_document"
    )
    assert (
        script.get_revision("20261115120000_named_output_recovery_document").down_revision
        == "20261115110000_network_retained_read_grant_ledger"
    )
    assert (
        script.get_revision("20261115110000_network_retained_read_grant_ledger").down_revision
        == "20261115100000_prescription_rollup_named_fingerprint"
    )
    assert (
        script.get_revision("20261115100000_prescription_rollup_named_fingerprint").down_revision
        == "20261114190000_cms_native_input_named_revision"
    )
    assert (
        script.get_revision("20261114190000_cms_native_input_named_revision").down_revision
        == "20261114180000_reference_family_named_generation"
    )
    assert (
        script.get_revision("20261114180000_reference_family_named_generation").down_revision
        == "20261114170000_source_profile_named_attachment"
    )
    assert (
        script.get_revision("20261114170000_source_profile_named_attachment").down_revision
        == "20261114160000_npi_named_generation"
    )
    assert (
        script.get_revision("20261114160000_npi_named_generation").down_revision
        == "20261114130000_named_preparation_catalog"
    )
    assert (
        script.get_revision("20261114130000_named_preparation_catalog").down_revision
        == "20261114020000_custom_import_snapshot_metadata"
    )
    assert script.get_revision("20261114020000_custom_import_snapshot_metadata").down_revision == (
        "20261114010000_custom_import_snapshot_names"
    )
    assert script.get_revision("20261114010000_custom_import_snapshot_names").down_revision == (
        "20261115010000_ms_drg_companion_tables"
    )
    assert (
        script.get_revision("20261115010000_ms_drg_companion_tables").down_revision
        == "20261113010000_address_canonical_space_normalization"
    )
    assert script.get_revision("20261113010000_address_canonical_space_normalization").down_revision == (
        "20261111010000_code_sets_publication_idempotency"
    )
    assert (
        script.get_revision("20261029010000_registry_source_inventory").down_revision
        == "20261028020000_registry_membership_refresh"
    )
    assert (
        script.get_revision("20261028020000_registry_membership_refresh").down_revision
        == "20261028010000_registry_fhir_catalog"
    )


def test_factorized_projection_precedes_the_unique_repository_head() -> None:
    """Preserve factorized pricing ancestry through the current unique registry head."""
    script = ScriptDirectory.from_config(Config("alembic.ini"))
    _assert_current_registry_head(script)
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
    assert (
        script.get_revision("20261006010000_nucc_reference_result_generation").down_revision
        == "20261007000000_custom_import_rejection_anti_joins"
    )
    factorized = script.get_revision("20260828120000_plan_pricing_factorized_projection")
    assert factorized.down_revision == ("20260829100000_activate_import_run_idempotency_scope")
    assert (
        script.get_revision("20260825150000_plan_pricing_card_projection").down_revision
        == "20260826090000_hospital_price_packed_blocks"
    )
    assert load_capacity_v2_migration().down_revision == ("20260801010000_uhc_semantic_layout_identity")
