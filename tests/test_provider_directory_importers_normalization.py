# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Regression tests for process/importers/provider_directory normalization and reverse_lookup."""

from __future__ import annotations

import datetime
import importlib
import io
import json
import subprocess
import sys
import typing
from contextlib import nullcontext
from types import SimpleNamespace
from typing import Any

import pytest

from process import provider_directory_cms_address as cms_address
from process.importers.provider_directory import (
    ProviderDirectoryFhirCommandOptions,
    bind_command_signature,
    normalization,
    reverse_lookup,
)

importer = importlib.import_module("process.provider_directory_fhir")

NORMALIZATION_SUBMODULES = (
    "process.importers.provider_directory.normalization.alohr",
    "process.importers.provider_directory.normalization.credentials",
    "process.importers.provider_directory.normalization.fhir_fields",
    "process.importers.provider_directory.normalization.fhir_profiles",
    "process.importers.provider_directory.normalization.fhir_resources",
    "process.importers.provider_directory.normalization.payer_overrides",
    "process.importers.provider_directory.normalization.primitives",
    "process.importers.provider_directory.normalization.seed_rows",
    "process.importers.provider_directory.normalization.source_selection",
    "process.importers.provider_directory.normalization.urls",
)

REVERSE_LOOKUP_SUBMODULES = (
    "process.importers.provider_directory.reverse_lookup.checkpoints",
    "process.importers.provider_directory.reverse_lookup.models",
    "process.importers.provider_directory.reverse_lookup.partition_config",
    "process.importers.provider_directory.reverse_lookup.partitions",
    "process.importers.provider_directory.reverse_lookup.seeds",
)

DIGEST_BOUND_MODULES = (
    "process.importers.provider_directory.normalization",
    *NORMALIZATION_SUBMODULES,
    "process.importers.provider_directory.reverse_lookup",
    *REVERSE_LOOKUP_SUBMODULES,
)

GOLDEN_NORMALIZATION_EXPORTS = (
    "_credential_spec_for_source",
    "_credential_request_options_for_source",
    "_fetch_oauth2_client_token_sync",
    "_normalized_insurance_plan_backbones",
    "_normalized_insurance_plan_benefits",
    "_normalized_insurance_plan_coverage",
    "_normalized_quantity",
    "_extension_url",
    "_reviewed_telehealth",
    "_append_alohr_provider_rows",
    "_append_alohr_organization_rows",
    "_location_contact_fields",
    "parse_capability",
    "parse_fhir_resource",
)

GOLDEN_REVERSE_LOOKUP_EXPORTS = (
    "FHIRAcquisitionContext",
    "_ResourceImportCancellation",
    "_PractitionerRoleReverseLookupState",
    "_mark_checkpointed_reverse_lookup_roles_seen",
    "_mark_postal_checkpointed_roles_seen",
    "_scan_practitioner_role_seed_rows",
    "_iter_scan_practitioner_role_seed_rows",
    "_scan_role_stage_seeds",
    "_scan_role_db_seed_rows",
    "_scan_practitioner_role_reverse_lookup_url",
    "_minimal_resource_id_rows",
    "_last_updated_partition_config",
)


def test_normalization_and_reverse_lookup_import_without_loading_monolith() -> None:
    """Importing normalization and reverse_lookup never transitively loads provider_directory_fhir."""
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, process.importers.provider_directory.normalization, "
                "process.importers.provider_directory.reverse_lookup; "
                "assert 'process.provider_directory_fhir' not in sys.modules"
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr


def test_normalization_reexports_all_extracted_symbols_identically() -> None:
    """Every extracted normalization symbol keeps exact object identity on the monolith."""
    submodule_exports: set[str] = set()
    for module_name in NORMALIZATION_SUBMODULES:
        module = importlib.import_module(module_name)
        exported_names = getattr(module, "__all__", ())
        assert exported_names, f"{module_name} must define non-empty __all__"
        for symbol_name in exported_names:
            submodule_exports.add(symbol_name)
            assert getattr(normalization, symbol_name) is getattr(module, symbol_name)
            assert hasattr(importer, symbol_name), f"process.provider_directory_fhir missing {symbol_name}"
            assert getattr(importer, symbol_name) is getattr(module, symbol_name)
    assert set(normalization.__all__) == submodule_exports
    for golden_name in GOLDEN_NORMALIZATION_EXPORTS:
        assert golden_name in submodule_exports
        assert getattr(importer, golden_name) is getattr(normalization, golden_name)


def test_reverse_lookup_reexports_all_extracted_symbols_identically() -> None:
    """Every extracted reverse_lookup symbol keeps exact object identity on the monolith."""
    submodule_exports: set[str] = set()
    for module_name in REVERSE_LOOKUP_SUBMODULES:
        module = importlib.import_module(module_name)
        exported_names = getattr(module, "__all__", ())
        assert exported_names, f"{module_name} must define non-empty __all__"
        for symbol_name in exported_names:
            submodule_exports.add(symbol_name)
            assert getattr(reverse_lookup, symbol_name) is getattr(module, symbol_name)
            assert hasattr(importer, symbol_name), f"process.provider_directory_fhir missing {symbol_name}"
            assert getattr(importer, symbol_name) is getattr(module, symbol_name)
    assert set(reverse_lookup.__all__) == submodule_exports
    for golden_name in GOLDEN_REVERSE_LOOKUP_EXPORTS:
        assert golden_name in submodule_exports
        assert getattr(importer, golden_name) is getattr(reverse_lookup, golden_name)


def test_extracted_symbols_resolve_runtime_type_hints() -> None:
    """Extracted functions and dataclasses resolve typing.get_type_hints() without NameError."""
    targets = (
        importer.FHIRAcquisitionContext,
        importer._ResourceImportCancellation,
        importer._PractitionerRoleReverseLookupState,
        importer.parse_capability,
        importer.parse_fhir_resource,
        importer._fhir_acquisition_fields,
        importer._fhir_resource_base_fields,
        importer._parse_practitioner_resource,
        importer._parse_location_resource,
        importer._append_alohr_provider_rows,
        importer._scan_practitioner_role_seed_rows,
        importer._iter_scan_practitioner_role_seed_rows,
        importer._mark_checkpointed_reverse_lookup_roles_seen,
        importer._last_updated_partition_config,
    )
    for target in targets:
        hints = typing.get_type_hints(target)
        assert isinstance(hints, dict) and hints


def test_package_root_exposes_normalization_and_reverse_lookup() -> None:
    """Top-level importer package exposes normalization and reverse_lookup alongside options."""
    pkg = importlib.import_module("process.importers.provider_directory")
    assert pkg.normalization is normalization
    assert pkg.reverse_lookup is reverse_lookup
    assert pkg.ProviderDirectoryFhirCommandOptions is ProviderDirectoryFhirCommandOptions
    assert pkg.bind_command_signature is bind_command_signature


def test_fhir_acquisition_context_honors_monolith_fetch_modes_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FHIRAcquisitionContext validates fetch_mode against monolith FHIR_FETCH_MODES."""
    monkeypatch.setattr(importer, "FHIR_FETCH_MODES", frozenset({"custom_probe_mode"}))
    ctx = importer.FHIRAcquisitionContext(
        fetch_mode="custom_probe_mode",
        semantic_projection_as_of=datetime.date(2026, 7, 1),
    )
    assert ctx.fetch_mode == "custom_probe_mode"
    with pytest.raises(ValueError, match="unsupported FHIR fetch mode"):
        importer.FHIRAcquisitionContext(fetch_mode="rest_bundle")


def test_credential_spec_and_oauth_honors_monolith_overrides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Credential lookup and OAuth2 token fetching honor monolith monkeypatches."""
    monkeypatch.setattr(importer, "source_proxy", SimpleNamespace(frozen_credentials=lambda _src: None))
    monkeypatch.setattr(
        importer,
        "_load_credentials_config",
        lambda: {
            "defaults": {"headers": {"X-Default": "1"}},
            "sources": {"src-cred": {"api_key": {"header": "X-Custom", "value": "secret-val"}}},
        },
    )
    spec = importer._credential_spec_for_source(
        {"source_id": "src-cred", "api_base": "https://fhir.example.org/r4", "org_name": "Example"}
    )
    assert spec["headers"] == {"X-Default": "1"}
    assert spec["api_key"] == {"header": "X-Custom", "value": "secret-val"}
    assert spec["_matched_by"] == ["defaults", "sources:src-cred"]


def test_oauth2_token_fetch_and_request_options_honor_monolith_overrides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """OAuth2 client-credentials fetch, cache reuse, and request options honor monolith seams."""
    token_requests: list[Any] = []

    def _open_token_request(_monolith: Any, request: Any, *, timeout: int = 15) -> Any:
        token_requests.append((request.full_url, timeout))
        return nullcontext(io.BytesIO(json.dumps({"access_token": "tok-123", "expires_in": 3600}).encode("utf-8")))

    monkeypatch.setattr(importer, "_OAUTH_TOKEN_CACHE", {})
    monkeypatch.setattr(
        importer,
        "source_selection",
        SimpleNamespace(
            open_token_request=_open_token_request,
            require_qualification_url=lambda _m, _u: None,
            is_credentialed_rest_source=lambda _m, _s: False,
            require_credentialed_rest_spec=lambda _m, _s, _spec: None,
        ),
    )
    oauth_spec = {
        "token_url": "https://auth.example.org/token",
        "client_id": "cid-1",
        "client_secret": "csec-1",
    }
    first_token = importer._fetch_oauth2_client_token_sync(oauth_spec, timeout=9)
    cached_token = importer._fetch_oauth2_client_token_sync(oauth_spec, timeout=9)
    assert first_token == "tok-123"
    assert cached_token == "tok-123"
    assert token_requests == [("https://auth.example.org/token", 9)]

    options = importer._credential_request_options_for_source(
        {"source_id": "src-oauth", "api_base": "https://fhir.example.org/r4"},
        "https://fhir.example.org/r4/Practitioner",
        spec={"oauth2": oauth_spec, "_matched_by": ["sources:src-oauth"]},
    )
    assert options["headers"]["Authorization"] == "Bearer tok-123"
    assert options["descriptor"] == {
        "matched_by": ["sources:src-oauth"],
        "header_names": ["Authorization"],
        "query_param_names": [],
    }


def test_insurance_plan_quantity_extension_and_telehealth_normalization() -> None:
    """InsurancePlan, quantity, extension URL, and telehealth normalization match contract."""
    assert importer._extension_url({"url": "HTTPS://Example.Org/Ext/|1.0"}) == "https://example.org/ext"
    assert importer._normalized_quantity({"value": 25, "unit": "USD", "code": "USD"}) == {
        "value": 25,
        "unit": "USD",
        "code": "USD",
    }
    plan_resource = {
        "resourceType": "InsurancePlan",
        "id": "plan-1",
        "plan": [{"type": [{"coding": [{"code": "gold"}]}], "network": [{"reference": "Organization/net-1"}]}],
        "coverage": [
            {
                "type": {"coding": [{"code": "medical"}]},
                "network": [{"reference": "Organization/net-2"}],
                "benefit": [
                    {
                        "type": {"coding": [{"code": "office"}]},
                        "requirement": "referral",
                        "limit": [{"value": {"value": 10, "unit": "visits"}, "code": {"coding": [{"code": "yr"}]}}],
                    }
                ],
            }
        ],
    }
    backbones = importer._normalized_insurance_plan_backbones(plan_resource)
    assert backbones[0]["network_refs"] == ["Organization/net-1"]
    coverage = importer._normalized_insurance_plan_coverage(plan_resource)
    assert coverage[0]["benefits"][0]["limits"][0]["value"] == {"value": 10, "unit": "visits"}

    telehealth_resource = {
        "extension": [
            {"url": "https://healthporta.com/fhir/provider-directory/telehealth", "valueBoolean": True},
            {
                "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/delivery-method",
                "extension": [
                    {"url": "type", "valueCodeableConcept": {"coding": [{"code": "virtual"}]}},
                    {"url": "virtualModalities", "valueCodeableConcept": {"coding": [{"code": "video"}]}},
                ],
            },
        ]
    }
    entries = importer._reviewed_telehealth(telehealth_resource)
    assert entries[0] == {"supported": True}
    assert entries[1]["supported"] is True
    assert entries[1]["virtual_modalities"] == [{"system": None, "code": "video", "display": None}]


def test_alohr_provider_rows_and_parse_override(monkeypatch: pytest.MonkeyPatch) -> None:
    """_append_alohr_provider_rows builds Practitioner, Location, and PractitionerRole rows."""
    fixed_now = datetime.datetime(2026, 7, 1, 12, 0, 0)
    monkeypatch.setattr(importer, "_now", lambda: fixed_now)
    rows_by_model: dict[type, list[dict[str, Any]]] = {}
    importer._append_alohr_provider_rows(
        rows_by_model,
        "alohr-src",
        {
            "providerId": "prov-42",
            "firstName": "Ada",
            "lastName": "Lovelace",
            "npi": "1234567893",
            "phone": "205-555-0100",
            "telehealth": True,
            "acceptingMedicaid": False,
            "address": {"street1": "100 Main St", "city": "Birmingham", "state": "AL", "zip": "35203"},
        },
        run_id="run-alohr-1",
    )
    assert len(rows_by_model[importer.ProviderDirectoryPractitioner]) == 1
    assert len(rows_by_model[importer.ProviderDirectoryLocation]) == 1
    role_rows = rows_by_model[importer.ProviderDirectoryPractitionerRole]
    assert len(role_rows) == 1
    assert rows_by_model[importer.ProviderDirectoryPractitioner][0]["observed_at"] == fixed_now
    assert rows_by_model[importer.ProviderDirectoryLocation][0]["observed_at"] == fixed_now
    assert role_rows[0]["observed_at"] == fixed_now
    assert role_rows[0]["telehealth"] == [{"supported": True}]
    assert role_rows[0]["accepting_medicaid"] is False

    seen_resource_types: list[str] = []
    monkeypatch.setattr(
        importer,
        "parse_fhir_resource",
        lambda _sid, resource, **_kw: seen_resource_types.append(str(resource.get("resourceType"))) or None,
    )
    importer._append_alohr_provider_rows(
        {},
        "alohr-src",
        {"providerId": "prov-43", "firstName": "Grace", "lastName": "Hopper"},
        run_id="run-alohr-2",
    )
    assert seen_resource_types == ["Practitioner", "PractitionerRole"]


def test_partition_config_validates_volatile_metadata_paths() -> None:
    """Partition config validates RFC 6901 volatile metadata paths via PartitionPlan.create."""
    base_settings = {
        "start": "2024-01-01T00:00:00Z",
        "end": "2025-01-01T00:00:00Z",
        "ceiling": 1000,
        "minimum_width_seconds": 3600,
    }
    valid_source = {
        "metadata_json": {
            importer.LAST_UPDATED_PARTITION_METADATA_KEY: {
                "enabled": True,
                "resources": {
                    "Practitioner": {**base_settings, "volatile_metadata_paths": ["/meta/lastUpdated"]},
                },
            }
        }
    }
    valid_config, valid_error = importer._last_updated_partition_config(valid_source, "Practitioner")
    assert valid_error is None
    assert valid_config is not None
    assert valid_config.volatile_metadata_paths == ("/meta/lastUpdated",)

    for bad_paths in (["/"], ["meta.lastUpdated"]):
        invalid_source = {
            "metadata_json": {
                importer.LAST_UPDATED_PARTITION_METADATA_KEY: {
                    "enabled": True,
                    "resources": {
                        "Practitioner": {**base_settings, "volatile_metadata_paths": bad_paths},
                    },
                }
            }
        }
        invalid_config, invalid_error = importer._last_updated_partition_config(invalid_source, "Practitioner")
        assert invalid_config is None
        assert invalid_error is not None and invalid_error.startswith("invalid_config:")


def test_default_resources_monolith_override_applies_across_extractors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Monkeypatching DEFAULT_RESOURCES on the monolith propagates to reverse_lookup and overrides."""
    monkeypatch.setattr(importer, "DEFAULT_RESOURCES", ("Practitioner",))
    supported = importer._source_supported_resource_types(
        {"metadata_json": {"provider_directory_supported_resources": ["Practitioner", "Location"]}}
    )
    enumerable = importer._source_fully_enumerable_resource_types(
        {"metadata_json": {"provider_directory_fully_enumerable_resources": ["Practitioner", "Location"]}}
    )
    assert supported == {"Practitioner"}
    assert enumerable == {"Practitioner"}
    caresource_override = importer._caresource_provider_directory_override(
        {"api_base": importer.CARESOURCE_PROVIDER_DIRECTORY_BASE}
    )
    molina_override = importer._molina_provider_directory_override(
        {"api_base": importer.MOLINA_PROVIDER_DIRECTORY_BASE}
    )
    washington_override = importer._washington_provider_directory_override(
        {"api_base": importer.WASHINGTON_PROVIDER_DIRECTORY_BASE}
    )
    assert caresource_override is not None
    assert molina_override is not None
    assert washington_override is not None
    assert caresource_override["metadata"]["provider_directory_supported_resources"] == ["Practitioner"]
    assert molina_override["metadata"]["provider_directory_supported_resources"] == ["Practitioner"]
    assert washington_override["metadata"]["provider_directory_supported_resources"] == ["Practitioner"]


def test_parse_capability_and_fhir_resource_honor_monolith_dispatch_overrides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """parse_capability and parse_fhir_resource dispatch through monolith seams."""
    monkeypatch.setattr(
        importer,
        "_capability_resource_support",
        lambda _payload: (["Location"], {"Location": ["name"]}),
    )
    capability = importer.parse_capability(
        {"source_id": "src-cap", "api_base": "https://fhir.example.org/r4"},
        {"fhirVersion": "4.0.1", "rest": [{"mode": "server", "resource": []}]},
        {"status": "ok", "url": "https://fhir.example.org/r4/metadata"},
    )
    assert capability["supported_resources"] == ["Location"]
    assert capability["search_params"] == {"Location": ["name"]}

    sentinel_result = (importer.ProviderDirectoryPractitioner, {"resource_id": "patched-prac"})
    monkeypatch.setattr(importer, "_parse_practitioner_resource", lambda *_args, **_kwargs: sentinel_result)
    parsed = importer.parse_fhir_resource("src-1", {"resourceType": "Practitioner", "id": "p-1"})
    assert parsed == sentinel_result


def test_location_contact_fields_honor_monolith_canonicalizer_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_location_contact_fields and _attach_location_contact_fields honor monolith monkeypatches."""
    monkeypatch.setattr(
        importer,
        "canonicalize_contact_batch",
        lambda rows: [
            {
                "phone_number": "2055550199",
                "fax_number_digits": "2055550188",
                "phone_extension": "42",
                "fax_extension": None,
            }
            for _ in rows
        ],
    )
    fields = importer._location_contact_fields("205-555-0199 x42", "205-555-0188", "US")
    assert fields == {
        "phone_number": "2055550199",
        "fax_number_digits": "2055550188",
        "phone_extension": "42",
        "fax_extension": None,
    }


@pytest.mark.asyncio
async def test_reverse_lookup_checkpoints_and_seeds_honor_monolith_overrides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reverse-lookup seed scanning and seen-marking honor monolith db and config overrides."""
    executed_statements: list[str] = []

    class FakeDB:
        async def status(self, sql: str, **kwargs: Any) -> int:
            executed_statements.append(sql)
            return 3

        async def all(self, sql: str, **kwargs: Any) -> list[tuple[str]]:
            executed_statements.append(sql)
            return [("prac-1",)] if kwargs.get("resource_type") == "Practitioner" else []

    monkeypatch.setattr(importer, "db", FakeDB())
    monkeypatch.setattr(importer, "_schema", lambda: "test_schema")
    monkeypatch.setattr(importer, "DEFAULT_UHC_ROLE_POSTAL_PARTITIONS_ENABLED", False)

    scan_source = {"source_id": "scan-1", "api_base": importer.SCAN_PROVIDER_DIRECTORY_BASE}
    assert importer._needs_practitioner_role_reverse_lookup(scan_source, "PractitionerRole") is True
    assert importer._minimal_resource_id_rows([{"resource_id": " r1 "}, {"resource_id": ""}]) == [{"resource_id": "r1"}]
    lookup_url = importer._scan_practitioner_role_reverse_lookup_url(
        scan_source,
        "practitioner",
        "Practitioner",
        "p-1",
        page_count=50,
    )
    assert lookup_url is not None and "practitioner=Practitioner%2Fp-1" in lookup_url

    options = importer.ScanPractitionerRoleFetchOptions(
        per_resource_limit=0,
        page_limit=0,
        page_count=50,
        timeout=15,
        source=scan_source,
        run_id="run-rl-1",
        resume_completed_seeds=True,
        seed_source_ids=("scan-1",),
        existing_seed_source_ids=("scan-1",),
    )
    seen_count = await importer._mark_checkpointed_reverse_lookup_roles_seen(options)
    assert seen_count == 3
    assert any('"test_schema"."provider_directory_practitioner_role"' in sql for sql in executed_statements)

    postal_count = await importer._mark_postal_checkpointed_roles_seen(
        {"source_id": "uhc-1", "api_base": importer.UHC_PROVIDER_DIRECTORY_BASE},
        ["uhc-1"],
        "run-rl-1",
        None,
    )
    assert postal_count == 3


@pytest.mark.asyncio
async def test_reverse_lookup_seed_iteration_honors_overrides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reverse-lookup seed iteration and alphabet overrides work via monolith seams."""
    scan_source = {"source_id": "scan-1", "api_base": importer.SCAN_PROVIDER_DIRECTORY_BASE}
    monkeypatch.setattr(importer, "SCAN_SEARCH_ALPHABET", ("A", "B"))
    monkeypatch.setattr(importer, "_source_resource_page_count", lambda _s, _rt, _pc: 25)
    scan_urls = importer._partitioned_resource_start_urls(scan_source, "Location", page_count=100)
    assert len(scan_urls) == 2
    assert all("_count=25" in url for url in scan_urls)

    async def _fake_db_seeds(_options: Any) -> Any:
        yield ("practitioner", "Practitioner", "prac-db-1")

    monkeypatch.setattr(importer, "_scan_role_db_seed_rows", _fake_db_seeds)
    seed_options = importer.ScanPractitionerRoleFetchOptions(
        per_resource_limit=0,
        page_limit=0,
        page_count=50,
        timeout=15,
        run_id="run-rl-2",
        source=scan_source,
        existing_seed_source_ids=("scan-1",),
        resume_completed_seeds=True,
    )
    collected_seeds = [seed async for seed in importer._iter_scan_practitioner_role_seed_rows({}, seed_options)]
    assert collected_seeds == [("practitioner", "Practitioner", "prac-db-1")]


@pytest.mark.asyncio
async def test_reverse_lookup_worker_state_flushes_checkpoints_via_overrides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reverse-lookup worker state batches and flushes checkpoints via monolith seams."""
    scan_source = {"source_id": "scan-1", "api_base": importer.SCAN_PROVIDER_DIRECTORY_BASE}
    seed_options = importer.ScanPractitionerRoleFetchOptions(
        per_resource_limit=0,
        page_limit=0,
        page_count=50,
        timeout=15,
        run_id="run-rl-2",
        source=scan_source,
        existing_seed_source_ids=("scan-1",),
        resume_completed_seeds=True,
    )
    upserted_batches: list[list[dict[str, Any]]] = []
    monkeypatch.setattr(importer, "_reverse_lookup_checkpoint_flush_rows", lambda: 2)
    monkeypatch.setattr(
        importer,
        "_reverse_lookup_checkpoint_row",
        lambda _s, rt, rid, run_id: {"resource_type": rt, "resource_id": rid, "run_id": run_id},
    )

    async def _fake_upsert(_model: type, rows: list[dict[str, Any]]) -> None:
        upserted_batches.append(rows)

    monkeypatch.setattr(importer, "_upsert_rows", _fake_upsert)

    state = importer._PractitionerRoleReverseLookupState(
        result_model=importer.ProviderDirectoryPractitionerRole,
        retained_resource_rows=[],
        streamed_rows=importer._StreamedResourceRowBuffer(
            importer.ProviderDirectoryPractitionerRole,
            row_batch_handler=None,
            row_batch_size=10,
            pending_row_items=[],
        ),
        retain_rows=True,
        page_limit=5,
        seen_role_ids=set(),
    )
    request = importer._PractitionerRoleReverseLookupRequest(
        source=scan_source,
        rows_by_resource={},
        options=seed_options,
        resource_timeout=15,
        deadline_at=None,
    )
    await state.add_completed_seed(request, "Practitioner", "p-1")
    assert upserted_batches == []
    await state.add_completed_seed(request, "Practitioner", "p-2")
    assert len(upserted_batches) == 1 and len(upserted_batches[0]) == 2
    await state.add_completed_seed(request, "Practitioner", "p-3")
    await state.flush_completed_seed_rows()
    assert len(upserted_batches) == 2 and upserted_batches[1][0]["resource_id"] == "p-3"


def test_cms_address_mapping_digest_binds_all_normalization_and_reverse_lookup_modules() -> None:
    """Every extracted normalization and reverse_lookup module is bound into cms_address._MODULES."""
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
            return raw + b"\n# normalization-digest-probe\n" if str(path_obj) == _target else raw

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(cms_address.Path, "read_bytes", _mutated_read_bytes)
            assert cms_address._mapping_digest(registry_source=False) != baseline_standard
            assert cms_address._mapping_digest(registry_source=True) != baseline_registry
