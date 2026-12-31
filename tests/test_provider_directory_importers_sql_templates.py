# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Regression tests for process/importers/provider_directory/sql_templates."""

from __future__ import annotations

import importlib
import subprocess
import sys
import typing
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy import Column, MetaData, Table
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.sql.sqltypes import JSON as SQLAlchemyJSON

from process import provider_directory_cms_address as cms_address
from process.importers.provider_directory import sql_templates

importer = importlib.import_module("process.provider_directory_fhir")

SQL_TEMPLATE_SUBMODULES = (
    "process.importers.provider_directory.sql_templates.expressions",
    "process.importers.provider_directory.sql_templates.payer_constants",
    "process.importers.provider_directory.sql_templates.protocol_constants",
    "process.importers.provider_directory.sql_templates.rendering",
    "process.importers.provider_directory.sql_templates.schema_constants",
)

DIGEST_BOUND_MODULES = (
    "process.importers.provider_directory.sql_templates",
    *SQL_TEMPLATE_SUBMODULES,
)

EXPECTED_SQL_TEMPLATE_EXPORTS = frozenset(
    {
        "AETNA_PROVIDER_DIRECTORY_DATA_BASE",
        "ALOHR_FHIR_PROVIDER_DIRECTORY_BASE",
        "ALOHR_GRAPHQL_RESOURCE_TYPES",
        "ALOHR_ORGANIZATION_QUERY",
        "ALOHR_PROBE_QUERY",
        "ALOHR_PROVIDER_QUERY",
        "ALOHR_PUBLIC_PROVIDER_DIRECTORY_BASE",
        "AMERIHEALTH_CARITAS_PLAN_CODES_BY_ALIAS",
        "AMERIHEALTH_CARITAS_SUPPORTED_RESOURCES",
        "ARKANSAS_PROVIDER_DIRECTORY_BASE",
        "ARTIFACT_SOURCE_CONTRACT_METADATA_KEYS",
        "BULK_EXPORT_CAPABILITY_REFRESH_ERRORS",
        "BULK_EXPORT_FENCING_ERRORS",
        "CANONICAL_RESOURCE_MODELS",
        "CARESOURCE_PROVIDER_DIRECTORY_BASE",
        "CENTENE_PROVIDER_DIRECTORY_DOC_URL",
        "CIGNA_PROVIDER_DIRECTORY_BASE",
        "CONTRA_COSTA_PROVIDER_DIRECTORY_BASE",
        "DEVOTED_PROVIDER_DIRECTORY_BASE",
        "EL_DORADO_COUNTY_LEGACY_PROVIDER_DIRECTORY_BASE",
        "EL_DORADO_COUNTY_PROVIDER_DIRECTORY_BASE",
        "EL_DORADO_COUNTY_PROVIDER_DIRECTORY_DOCUMENT_URL",
        "ENDPOINT_DATASET_ACQUISITION_ABANDONED",
        "ENDPOINT_DATASET_ACQUISITION_RETIRED",
        "ENDPOINT_DATASET_SUPERSEDED",
        "ENDPOINT_DATASET_VALIDATED",
        "ENDPOINT_DATASET_VERIFICATION_BASELINE",
        "ENDPOINT_DATASET_VERIFICATION_MISMATCH",
        "EXPECTED_NONEMPTY_RESOURCES_BY_BASE",
        "FHIR_FETCH_MODES",
        "FHIR_OFFSET_PAGINATION_BASES",
        "FHIR_ONBOARDING_GATEWAY_HOSTS",
        "FHIR_SYNTHETIC_OFFSET_PAGINATION_BASES",
        "FHIR_SYNTHETIC_ROW_OFFSET_PAGINATION_BASES",
        "FHIR_SYNTHETIC_SKIP_PAGINATION_BASES",
        "FLORIDA_BLUE_PROVIDER_DIRECTORY_BASE",
        "HAP_PROVIDER_DIRECTORY_BASE",
        "HUMANA_PROVIDER_DIRECTORY_BASE",
        "IEHP_PROVIDER_DIRECTORY_BASE",
        "IMMUTABLE_ENDPOINT_DATASET_STATUSES",
        "INDEPENDENCE_PROVIDER_DIRECTORY_BASE",
        "IOWA_MEDICAID_PROVIDER_DIRECTORY_BASE",
        "LAST_UPDATED_PARTITION_METADATA_KEY",
        "LINKED_REFERENCE_FIELDS",
        "LINKED_RESOURCE_TYPES",
        "MAINE_PROVIDER_DIRECTORY_BASE",
        "MAINE_SUPPORTED_RESOURCES",
        "MISSOURI_PROVIDER_DIRECTORY_BASE",
        "MOLINA_PROVIDER_DIRECTORY_BASE",
        "MOLINA_QUOTA_DURATION_PATTERN",
        "NETSMART_PROVIDER_DIRECTORY_BASES",
        "PAGINATION_CHECKPOINT_API_BASES",
        "PENNSYLVANIA_MEDICAID_PROVIDER_DIRECTORY_BASE",
        "PLAN_NET_ACCEPTING_PATIENTS_CODES",
        "PLAN_NET_DELIVERY_METHOD_EXTENSION_URLS",
        "PLAN_NET_NETWORK_REFERENCE_EXTENSION_URLS",
        "PLAN_NET_NEW_PATIENTS_EXTENSION_URLS",
        "POSTGRES_IDENTIFIER_MAX_LENGTH",
        "PROVIDER_DIRECTORY_ADDRESS_CORROBORATION_INDEXES",
        "PROVIDER_DIRECTORY_ADMISSION_MUTABLE_METADATA_KEYS",
        "PROVIDER_DIRECTORY_ARTIFACT_RESOURCE_TYPES",
        "PROVIDER_DIRECTORY_ARTIFACT_TARGET_PREREQUISITES",
        "PROVIDER_DIRECTORY_ARTIFACT_TARGET_RESOURCE_ALTERNATIVES",
        "PROVIDER_DIRECTORY_ARTIFACT_TARGET_RESOURCE_TYPES",
        "PROVIDER_DIRECTORY_BLOCKER_REGISTRY_PATH",
        "PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_METADATA_KEY",
        "PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_METADATA_KEY",
        "PROVIDER_DIRECTORY_ENDPOINT_ACQUISITION_MANIFEST_PATH",
        "PROVIDER_DIRECTORY_NETWORK_CATALOG_INDEX_SUFFIXES",
        "PROVIDER_DIRECTORY_PUBLISH_ARTIFACT_TARGETS",
        "PROVIDER_DIRECTORY_PUBLISH_ARTIFACT_TARGET_ALIASES",
        "RESOURCE_ENDPOINT_FIELDS",
        "RESOURCE_MODELS",
        "RESOURCE_MODELS_BY_TYPE",
        "RESOURCE_TYPES_BY_MODEL",
        "REST_PAGE_PREFETCH_DETERMINISTIC_API_BASES",
        "REVIEWED_ACCEPTING_MEDICAID_EXTENSION_URLS",
        "REVIEWED_PRACTITIONER_ROLE_PARTITION_RESOURCES",
        "REVIEWED_PROVIDER_DIRECTORY_CAMPAIGN_BY_SEED_ID",
        "REVIEWED_TELEHEALTH_EXTENSION_URLS",
        "SAN_BERNARDINO_COUNTY_PROVIDER_DIRECTORY_BASE",
        "SAN_MATEO_COUNTY_PROVIDER_DIRECTORY_BASE",
        "SCAN_EXPECTED_NONEMPTY_RESOURCES",
        "SCAN_LAST_UPDATED_PARTITION_RESOURCES",
        "SCAN_PRACTITIONER_ROLE_REVERSE_LOOKUP_PARAMS",
        "SEMANTIC_PROJECTION_AS_OF_METADATA_KEY",
        "SERVER_ISSUED_SUBSET_ACQUISITION_METADATA_KEYS",
        "SERVER_ISSUED_SUBSET_ARTIFACT_METADATA_KEYS",
        "SIMPRA_PROVIDER_DIRECTORY_BASE",
        "SOURCE_MODELS",
        "STATE_EXPECTED_NONEMPTY_RESOURCES",
        "TMHP_PROVIDER_DIRECTORY_BASE",
        "TWIN_ROOT_ACQUISITION_METADATA_KEYS",
        "UHC_PLAN_GRAPH_RESOURCE_TYPES",
        "UHC_PROVIDER_DIRECTORY_BASE",
        "UHC_SUPPORTED_RESOURCES",
        "US_STATE_ABBRS",
        "US_STATE_FIPS_TO_ABBR",
        "WASHINGTON_PROVIDER_DIRECTORY_BASE",
        "WYOMING_PROVIDER_DIRECTORY_BASE",
        "_ARTIFACT_SELECTION_RECEIPT_METADATA_KEYS",
        "_PROFILE_AFFECTED_NPI_DELTA_SQL_CONTRACT",
        "_PROFILE_AFFECTED_NPI_SOURCE_SQL_CONTRACT",
        "_PROFILE_COPY_EVIDENCE_SQL_CONTRACT",
        "_PROFILE_COPY_PROFILES_SQL_CONTRACT",
        "_PROFILE_DELTA_INSERT_SQL_CONTRACT",
        "_PROFILE_EVIDENCE_COUNT_SQL_CONTRACT",
        "_PROFILE_EVIDENCE_INSERT_SQL_CONTRACT",
        "_PROFILE_INSERT_SQL_CONTRACT",
        "_bounded_identifier",
        "_canonical_contact_number_expr",
        "_contact_country_key_expr",
        "_contact_digits_expr",
        "_contact_extension_expr",
        "_contact_main_expr",
        "_contact_pair_sql_context",
        "_country_restore_default_us_sql",
        "_country_restore_sql",
        "_provider_directory_index_elements_sql",
        "_provider_directory_profile_target_coordinates",
        "_provider_directory_proof_resource_scope",
        "_q",
        "_qt",
        "_render_provider_directory_sql",
        "_schema",
        "_sql_ref_matches_resource",
        "_sql_reference_resource_id",
        "_sql_string_literal",
        "_state_fips_restore_sql",
        "_unscoped_qt",
    }
)


def test_sql_templates_import_without_loading_monolith() -> None:
    """Importing sql_templates never transitively loads process.provider_directory_fhir."""
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, process.importers.provider_directory.sql_templates; "
                "assert 'process.provider_directory_fhir' not in sys.modules"
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr


def test_sql_templates_reexports_complete_inventory_identically() -> None:
    """All 130 extracted symbols match the pinned inventory and keep exact object identity."""
    submodule_exports: set[str] = set()
    for module_name in SQL_TEMPLATE_SUBMODULES:
        module = importlib.import_module(module_name)
        exported_names = getattr(module, "__all__", ())
        assert exported_names, f"{module_name} must define non-empty __all__"
        for symbol_name in exported_names:
            submodule_exports.add(symbol_name)
            assert getattr(sql_templates, symbol_name) is getattr(module, symbol_name)
            assert hasattr(importer, symbol_name), f"process.provider_directory_fhir missing {symbol_name}"
            assert getattr(importer, symbol_name) is getattr(module, symbol_name)
    assert set(sql_templates.__all__) == EXPECTED_SQL_TEMPLATE_EXPORTS
    assert submodule_exports == EXPECTED_SQL_TEMPLATE_EXPORTS


def test_package_root_exposes_sql_templates_and_key_templates_hold_contract() -> None:
    """Top-level package exposes sql_templates and critical GraphQL/table templates stay intact."""
    pkg = importlib.import_module("process.importers.provider_directory")
    assert pkg.sql_templates is sql_templates
    assert "query ALOHR_PROVIDER_FIND" in importer.ALOHR_PROVIDER_QUERY
    assert "acceptingMedicaid" in importer.ALOHR_PROVIDER_QUERY
    assert "query ALOHR_ORG_FIND" in importer.ALOHR_ORGANIZATION_QUERY
    assert "query ALOHR_HEALTH" in importer.ALOHR_PROBE_QUERY
    assert len(importer.US_STATE_FIPS_TO_ABBR) == 56
    assert "bulk_export_checkpoint_ownership_lost" in importer.BULK_EXPORT_FENCING_ERRORS
    assert importer.UHC_PROVIDER_DIRECTORY_BASE in importer.PAGINATION_CHECKPOINT_API_BASES


def test_sql_templates_functions_resolve_runtime_type_hints() -> None:
    """Every extracted sql_templates helper resolves typing.get_type_hints() cleanly."""
    targets = (
        importer._render_provider_directory_sql,
        importer._provider_directory_proof_resource_scope,
        importer._schema,
        importer._q,
        importer._unscoped_qt,
        importer._qt,
        importer._provider_directory_profile_target_coordinates,
        importer._provider_directory_index_elements_sql,
        importer._bounded_identifier,
        importer._sql_string_literal,
        importer._sql_ref_matches_resource,
        importer._sql_reference_resource_id,
        importer._state_fips_restore_sql,
        importer._country_restore_sql,
        importer._country_restore_default_us_sql,
        importer._contact_main_expr,
        importer._contact_digits_expr,
        importer._contact_country_key_expr,
        importer._canonical_contact_number_expr,
        importer._contact_pair_sql_context,
        importer._contact_extension_expr,
    )
    for target in targets:
        hints = typing.get_type_hints(target)
        assert isinstance(hints, dict) and hints


def test_spec_paths_resolve_to_repository_root_specs() -> None:
    """Moved specs/ paths resolve to the same repo-root files as process/provider_directory_fhir.py."""
    assert importer.__file__ is not None
    repo_root = Path(importer.__file__).resolve().parents[1]
    assert importer.PROVIDER_DIRECTORY_BLOCKER_REGISTRY_PATH == (
        repo_root / "specs/provider_directory_blocker_registry.json"
    )
    assert importer.PROVIDER_DIRECTORY_ENDPOINT_ACQUISITION_MANIFEST_PATH == (
        repo_root / "specs/provider_directory_endpoint_acquisition_manifest.json"
    )
    assert importer.PROVIDER_DIRECTORY_BLOCKER_REGISTRY_PATH.is_file()
    assert importer.PROVIDER_DIRECTORY_ENDPOINT_ACQUISITION_MANIFEST_PATH.is_file()


def test_render_and_proof_scope_honor_monolith_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """_render_provider_directory_sql and _provider_directory_proof_resource_scope honor seams."""
    monkeypatch.setattr(
        importer,
        "profile_artifact",
        SimpleNamespace(_render_sql_template=lambda name, tokens: f"SELECT {name}:{tokens['k']}"),
    )
    assert importer._render_provider_directory_sql("demo.sql", {"k": "v"}) == "\nSELECT demo.sql:v    "

    def _dynamic_resources() -> typing.Iterator[str]:
        monkeypatch.setattr(
            importer,
            "LINKED_REFERENCE_FIELDS",
            {"PractitionerRole": {"CustomFamily": ("custom_ref",)}},
        )
        yield "PractitionerRole"

    assert importer._provider_directory_proof_resource_scope(_dynamic_resources()) == (
        "CustomFamily",
        "PractitionerRole",
    )


def test_qt_and_profile_target_coordinates_honor_monolith_overrides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_qt and _provider_directory_profile_target_coordinates route through monolith seams."""
    assert importer._qt("mrf", "provider_directory_location") == '"mrf"."provider_directory_location"'

    token = importer._PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES.set(
        {
            "provider_directory_location": "stage_location",
            "named_tbl": ("named_schema", "named_rel"),
            "custom_evidence": "stage_evidence",
        }
    )
    try:
        captured_calls: list[tuple[Any, str, Any]] = []
        monkeypatch.setattr(
            importer,
            "source_adapters",
            SimpleNamespace(
                named_artifact_input_relation=lambda mod, tbl, scoped: (
                    captured_calls.append((mod, tbl, scoped)) or f'"{scoped[0]}"."{scoped[1]}"'
                )
            ),
        )
        assert importer._qt("mrf", "named_tbl") == '"named_schema"."named_rel"'
        assert captured_calls == [(importer, "named_tbl", ("named_schema", "named_rel"))]

        monkeypatch.setattr(importer, "_unscoped_qt", lambda sch, tbl: f"UNSCOPED:{sch}.{tbl}")
        assert importer._qt("mrf", "provider_directory_location") == "UNSCOPED:mrf.stage_location"

        monkeypatch.setattr(
            importer,
            "profile_artifact",
            SimpleNamespace(PROFILE_EVIDENCE_TABLE="custom_evidence", PROFILE_TABLE="custom_profile"),
        )
        coordinates = importer._provider_directory_profile_target_coordinates("mrf")
        assert coordinates == {
            "evidence": {"schema": "mrf", "name": "stage_evidence"},
            "profile": {"schema": "mrf", "name": "custom_profile"},
        }
    finally:
        importer._PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES.reset(token)


def test_schema_quoting_index_elements_and_identifier_seams(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_schema, _q, _unscoped_qt, _provider_directory_index_elements_sql, and _bounded_identifier honor seams."""
    monkeypatch.setattr(importer, "os", SimpleNamespace(getenv=lambda _k: "patched_schema"))
    assert importer._schema() == "patched_schema"
    assert importer._q('tbl"1') == '"tbl""1"'
    assert importer._sql_string_literal("O'Hare") == "'O''Hare'"
    assert importer._bounded_identifier("short_name") == "short_name"

    metadata = MetaData()
    sample_table = Table(
        "sample_tbl",
        metadata,
        Column("payload_json", SQLAlchemyJSON),
        Column("payload_jsonb", JSONB),
    )
    fake_model = SimpleNamespace(__table__=sample_table)
    index_spec = {"using": "gin", "index_elements": ("payload_json", "payload_jsonb")}
    assert importer._provider_directory_index_elements_sql(fake_model, index_spec) == (
        '("payload_json"::jsonb), payload_jsonb'
    )

    with monkeypatch.context() as mp:
        mp.setattr(importer, "_q", lambda name: f"`{name}`")
        assert importer._unscoped_qt("s", "t") == "`s`.`t`"
        assert importer._provider_directory_index_elements_sql(fake_model, index_spec) == (
            "(`payload_json`::jsonb), payload_jsonb"
        )

    with monkeypatch.context() as mp:
        mp.setattr(importer, "JSONB", SQLAlchemyJSON)
        assert importer._provider_directory_index_elements_sql(fake_model, index_spec) == "payload_json, payload_jsonb"

    with monkeypatch.context() as mp:
        mp.setattr(importer, "SQLAlchemyJSON", JSONB)
        assert importer._provider_directory_index_elements_sql(fake_model, index_spec) == "payload_json, payload_jsonb"

    monkeypatch.setattr(importer, "POSTGRES_IDENTIFIER_MAX_LENGTH", 20)
    monkeypatch.setattr(
        importer,
        "hashlib",
        SimpleNamespace(sha1=lambda _raw: SimpleNamespace(hexdigest=lambda: "deadbeefcafebabe")),
    )
    assert importer._bounded_identifier("very_long_provider_directory_index_name") == "very_long_p_deadbeef"


def test_reference_restore_and_contact_expression_seams(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reference, FIPS/country restore, and contact SQL expression helpers honor monolith seams."""
    with monkeypatch.context() as mp:
        mp.setattr(
            importer,
            "profile_artifact",
            SimpleNamespace(fhir_reference_resource_id_sql=lambda ref, rtype: f"REF({ref},{rtype})"),
        )
        assert importer._sql_reference_resource_id("r.ref", "Location") == "REF(r.ref,Location)"
        assert importer._sql_ref_matches_resource("r.ref", "Location", "l.id") == "(REF(r.ref,Location) = l.id)"

    with monkeypatch.context() as mp:
        mp.setattr(importer, "_sql_reference_resource_id", lambda ref, rtype: f"CUSTOM({ref},{rtype})")
        assert importer._sql_ref_matches_resource("r.ref", "Location", "l.id") == "(CUSTOM(r.ref,Location) = l.id)"

    with monkeypatch.context() as mp:
        mp.setattr(importer, "US_STATE_FIPS_TO_ABBR", {"06": "CA"})
        fips_sql = importer._state_fips_restore_sql("loc.state_name")
        assert "WHEN '06' THEN 'CA'" in fips_sql and "WHEN '01'" not in fips_sql

    with monkeypatch.context() as mp:
        mp.setattr(importer, "_country_restore_sql", lambda expr: f"COUNTRY({expr})")
        assert importer._country_restore_default_us_sql("loc.c") == "COALESCE(NULLIF((COUNTRY(loc.c)), ''), 'US')"

    with monkeypatch.context() as mp:
        mp.setattr(importer, "_contact_main_expr", lambda expr: f"MAIN({expr})")
        assert importer._contact_digits_expr("loc.p") == "regexp_replace(MAIN(loc.p), '[^0-9]', '', 'g')"

    with monkeypatch.context() as mp:
        mp.setattr(importer, "_contact_digits_expr", lambda expr: f"DIG({expr})")
        mp.setattr(importer, "_contact_country_key_expr", lambda expr: f"CC({expr})")
        mp.setattr(importer, "_contact_main_expr", lambda expr: f"MAIN({expr})")
        canon_sql = importer._canonical_contact_number_expr("loc.p", "loc.c")
        assert "DIG(loc.p)" in canon_sql and "CC(loc.c)" in canon_sql and "MAIN(loc.p)" in canon_sql

    with monkeypatch.context() as mp:
        mp.setattr(importer, "_canonical_contact_number_expr", lambda expr, cc: f"CANON({expr},{cc})")
        assert importer._contact_pair_sql_context("loc", "loc.p", "loc.f", "loc.c") == {
            "loc_phone_number_expr": "CANON(loc.p,loc.c)",
            "loc_fax_number_expr": "CANON(loc.f,loc.c)",
        }
    assert "regexp_replace" in importer._contact_extension_expr("loc.p")


def test_cms_address_mapping_digest_binds_all_sql_templates_modules() -> None:
    """Every extracted sql_templates module is bound into cms_address._MODULES."""
    for module_name in DIGEST_BOUND_MODULES:
        assert module_name in cms_address._MODULES

    baseline_standard = cms_address._mapping_digest(registry_source=False)
    baseline_registry = cms_address._mapping_digest(registry_source=True)
    assert baseline_standard != baseline_registry

    original_read_bytes = cms_address.Path.read_bytes
    for module_name in DIGEST_BOUND_MODULES:
        target_path = importlib.import_module(module_name).__file__
        assert target_path is not None

        def _mutated_read_bytes(
            path_obj: Any,
            *,
            _target: str = target_path,
            _orig: Any = original_read_bytes,
        ) -> bytes:
            raw = _orig(path_obj)
            return raw + b"\n# sql-templates-digest-probe\n" if str(path_obj) == _target else raw

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(cms_address.Path, "read_bytes", _mutated_read_bytes)
            assert cms_address._mapping_digest(registry_source=False) != baseline_standard
            assert cms_address._mapping_digest(registry_source=True) != baseline_registry
