# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import asyncio
import datetime as dt
import importlib
import importlib.util
import io
import json
import types
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import AsyncMock, Mock, call

import pytest
import sqlalchemy as sa
from arq.jobs import serialize_job as arq_serialize_job
from sanic.exceptions import BadRequest, Forbidden, NotFound, SanicException
from sqlalchemy.exc import IntegrityError

from api import control, control_imports
from api import control_ptg_v4_recovery as v4_recovery_control
from api import metrics as api_metrics
from api.control import _require_control_auth
from api.control_imports import (
    _enqueue_import_start,
    _remove_queued_job,
    _set_cancel_flag,
    create_import_run,
    finalize_import_run,
    importer_registry,
    normalize_run,
    parse_ptg_toc_preview,
)
from api.provider_directory_sources import provider_directory_source_catalog
from db.models import ImportRun
from process.ext import utils as process_utils
from process.ptg_allowed_amount_blank import ALLOWED_AMOUNT_BLANK_ERROR

mrf_source_discovery = importlib.import_module("process.mrf_source_discovery")

CONTROL_HEADERS = {"Authorization": "Bearer secret"}


def authed_request(**kwargs):
    kwargs.setdefault("headers", CONTROL_HEADERS)
    kwargs.setdefault("args", {})
    return types.SimpleNamespace(**kwargs)


def _assert_core_importer_contracts(importer_by_name):
    """Verify core discovery and archive importer contracts."""
    assert "ptg" in importer_by_name
    assert importer_by_name["ptg"]["kind"] == "discovered"
    assert importer_by_name["claims-pricing"]["lifecycle"] == "start_finish"
    assert importer_by_name["claims-pricing"]["enqueue_adapter"] == "arq_single_job"
    assert importer_by_name["ptg"]["enqueue_adapter"] == "arq_single_job"
    assert importer_by_name["mrf-source-discovery"]["family"] == "mrf"
    assert importer_by_name["mrf-source-discovery"]["enqueue_adapter"] == "arq_single_job"
    assert importer_by_name["mrf-source-discovery"]["schedulable"] is True
    assert importer_by_name["mrf-source-discovery"]["cancelable"] is True
    assert importer_by_name["address-archive-v2-migrate"]["family"] == "provider"
    assert importer_by_name["address-archive-v2-migrate"]["enqueue_adapter"] == "arq_single_job"
    assert importer_by_name["address-archive-v2-migrate"]["queue"] == "arq:AddressArchive"
    assert importer_by_name["address-archive-v2-migrate"]["cancelable"] is True


def _assert_alias_importer_contracts(importer_by_name):
    """Verify reviewed alias, strict backfill, and revoke control inputs."""
    formatted_importer = importer_by_name["address-formatted-address"]
    assert formatted_importer["family"] == "provider"
    assert formatted_importer["queue"] == "arq:AddressArchive"
    assert formatted_importer["cancelable"] is True
    assert {param["name"] for param in formatted_importer["params_schema"]} >= {"batch_size"}
    assert importer_by_name["address-numeric-grid-alias"]["family"] == "provider"
    assert importer_by_name["address-numeric-grid-alias"]["queue"] == "arq:AddressArchive"
    assert importer_by_name["address-numeric-grid-alias"]["cancelable"] is True
    assert {param["name"] for param in importer_by_name["address-numeric-grid-alias"]["params_schema"]} >= {
        "mode",
        "state_code",
        "zip_prefix",
        "alias_run_id",
        "expected_candidate_sha256",
        "reviewed_by",
        "alias_kind",
    }
    assert importer_by_name["address-strict-source-backfill"]["family"] == "provider"
    assert importer_by_name["address-strict-source-backfill"]["queue"] == "arq:AddressArchive"
    assert importer_by_name["address-strict-source-backfill"]["cancelable"] is True
    assert {param["name"] for param in importer_by_name["address-strict-source-backfill"]["params_schema"]} >= {
        "alias_run_id",
        "expected_candidate_sha256",
        "reviewed_by",
        "max_targets",
    }
    assert importer_by_name["address-numeric-grid-alias-revoke"]["family"] == "provider"
    assert importer_by_name["address-numeric-grid-alias-revoke"]["queue"] == "arq:AddressArchive"
    assert importer_by_name["address-numeric-grid-alias-revoke"]["cancelable"] is True
    assert {param["name"] for param in importer_by_name["address-numeric-grid-alias-revoke"]["params_schema"]} >= {
        "source_address_key",
        "expected_target_address_key",
        "reason",
        "reviewed_by",
        "alias_kind",
    }


def _assert_provider_importer_contracts(importer_by_name):
    """Verify Provider Directory and regional profile worker contracts."""
    assert importer_by_name["provider-directory-fhir"]["family"] == "provider"
    assert importer_by_name["provider-directory-fhir"]["enqueue_adapter"] == "arq_single_job"
    assert importer_by_name["provider-directory-fhir"]["queue"] == "arq:ProviderDirectoryFHIR"
    assert importer_by_name["provider-directory-fhir"]["schedulable"] is True
    assert importer_by_name["provider-directory-fhir"]["cancelable"] is True
    florida_profile = importer_by_name["florida-mqa-profile"]
    assert florida_profile["family"] == "provider"
    assert florida_profile["enqueue_adapter"] == "arq_single_job"
    assert florida_profile["queue"] == "arq:FloridaMQAProfile"
    assert florida_profile["depends_on"] == []
    assert florida_profile["dependency_authority"] == "scheduler"
    assert florida_profile["cancelable"] is False
    assert {param["name"] for param in florida_profile["params_schema"]} >= {
        "sources",
        "max_providers",
        "only_matched",
        "publish_partial",
        "allow_volume_drop",
    }


def test_importer_registry_exposes_ptg_and_finish_lifecycle():
    """Verify importer registry exposes PTG and finish lifecycle."""
    importer_by_name = {entry["name"]: entry for entry in importer_registry()}
    _assert_core_importer_contracts(importer_by_name)
    _assert_alias_importer_contracts(importer_by_name)
    _assert_provider_importer_contracts(importer_by_name)


def test_importer_registry_exposes_provider_directory_params():
    """Provider acquisition exposes typed source inputs, refresh choices and limits."""
    importer_by_name = {entry["name"]: entry for entry in importer_registry()}

    resources_param = next(
        param for param in importer_by_name["provider-directory-fhir"]["params_schema"] if param["name"] == "resources"
    )
    assert resources_param["type"] == "text"
    assert "JSON array" in resources_param["help"]
    assert any(
        param["name"] == "source_query" and param["type"] == "text"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )
    assert any(
        param["name"] == "retest_results_path" and param["type"] == "text"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )
    assert any(
        param["name"] == "retest_results_url" and param["type"] == "text"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )
    assert any(
        param["name"] == "credential_config_file" and param["type"] == "text"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )
    provider_directory_refresh_preset = next(
        param
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
        if param["name"] == "refresh_preset"
    )
    assert provider_directory_refresh_preset["type"] == "choice"
    assert "monthly-full" in provider_directory_refresh_preset["choices"]
    assert any(
        param["name"] == "include_supplemental_catalogs" and param["type"] == "boolean"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )
    assert any(
        param["name"] == "resource_limit" and param["type"] == "integer"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )
    assert any(
        param["name"] == "resource_deadline_seconds" and param["type"] == "integer"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )
    assert any(
        param["name"] == "linked_resource_deadline_seconds" and param["type"] == "integer"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )


def test_importer_registry_exposes_provider_publication_params():
    """Provider publication exposes refresh, backfill and artifact controls."""
    importer_by_name = {entry["name"]: entry for entry in importer_registry()}

    assert any(
        param["name"] == "full_refresh" and param["type"] == "boolean"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )
    assert any(
        param["name"] == "stale_cleanup" and param["type"] == "boolean"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )
    assert any(
        param["name"] == "publish_artifacts" and param["type"] == "boolean"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )
    assert any(
        param["name"] == "publish_after_acquisition" and param["type"] == "boolean"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )
    assert any(
        param["name"] == "canonical_backfill_only" and param["type"] == "boolean"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )
    assert any(
        param["name"] == "contact_backfill_only" and param["type"] == "boolean"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )
    assert any(
        param["name"] == "dataset_followup_only" and param["type"] == "boolean"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )
    assert any(
        param["name"] == "publish_artifacts_only" and param["type"] == "boolean"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )
    assert any(
        param["name"] == "full_address_artifact_rebuild" and param["type"] == "boolean"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )
    assert any(
        param["name"] == "publish_artifacts_targets" and param["type"] == "text"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )
    assert any(
        param["name"] == "publish_corroboration" and param["type"] == "boolean"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )


def test_importer_registry_exposes_provider_worker_params():
    """Provider workers expose batch, concurrency, timeout and access controls."""
    importer_by_name = {entry["name"]: entry for entry in importer_registry()}

    assert any(
        param["name"] == "stream_batch_size" and param["type"] == "integer"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )
    assert any(
        param["name"] == "bulk_export" and param["type"] == "boolean"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )
    assert any(
        param["name"] == "source_concurrency" and param["type"] == "integer"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )
    assert any(
        param["name"] == "concurrency" and param["type"] == "integer"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )
    assert any(
        param["name"] == "timeout" and param["type"] == "integer"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )
    assert any(
        param["name"] == "open_only" and param["type"] == "boolean"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )
    assert any(
        param["name"] == "include_auth_required" and param["type"] == "boolean"
        for param in importer_by_name["provider-directory-fhir"]["params_schema"]
    )


def test_importer_registry_exposes_reference_and_discovery_params():
    """Reference and graph importers retain lifecycle and source-input contracts."""
    importer_by_name = {entry["name"]: entry for entry in importer_registry()}

    assert importer_by_name["code-sets"]["enqueue_adapter"] == "arq_single_job"
    assert importer_by_name["ms-drg"]["family"] == "reference"
    assert importer_by_name["ms-drg"]["enqueue_adapter"] == "arq_single_job"
    assert importer_by_name["clinical-reference"]["enqueue_adapter"] == "arq_single_job"
    assert importer_by_name["terminology-synonyms"]["family"] == "reference"
    assert importer_by_name["terminology-synonyms"]["enqueue_adapter"] == "arq_single_job"
    assert importer_by_name["terminology-synonyms"]["queue"] == "arq:TerminologySynonyms"
    assert importer_by_name["terminology-synonyms"]["depends_on"] == []
    assert importer_by_name["terminology-synonyms"]["dependency_authority"] == "scheduler"
    assert importer_by_name["geo"]["enqueue_adapter"] == "arq_single_job"
    assert importer_by_name["geo-census"]["enqueue_adapter"] == "arq_single_job"
    assert importer_by_name["plan-attributes"]["enqueue_adapter"] == "arq_single_job"
    assert importer_by_name["npi"]["schedulable"] is True
    assert importer_by_name["npi"]["depends_on"] == []
    assert importer_by_name["ptg"]["cancelable"] is True
    assert importer_by_name["npi"]["cancelable"] is True
    assert importer_by_name["claims-pricing"]["cancelable"] is False
    assert any(param["name"] == "toc_url" and param["multiple"] for param in importer_by_name["ptg"]["params_schema"])


def test_importer_registry_exposes_discovery_params():
    """Source discovery exposes bounded crawling and file-probe controls."""
    importer_by_name = {entry["name"]: entry for entry in importer_registry()}

    assert any(
        param["name"] == "check_urls" and param["is_flag"]
        for param in importer_by_name["mrf-source-discovery"]["params_schema"]
    )
    assert any(
        param["name"] == "concurrency" and param["type"] == "integer"
        for param in importer_by_name["mrf-source-discovery"]["params_schema"]
    )
    assert any(
        param["name"] == "crawl_target_limit" and param["type"] == "integer"
        for param in importer_by_name["mrf-source-discovery"]["params_schema"]
    )
    assert any(
        param["name"] == "source_entity_types" and param["type"] == "text"
        for param in importer_by_name["mrf-source-discovery"]["params_schema"]
    )
    assert any(
        param["name"] == "source_payer_query" and param["type"] == "text"
        for param in importer_by_name["mrf-source-discovery"]["params_schema"]
    )
    assert any(
        param["name"] == "probe_files" and param["is_flag"]
        for param in importer_by_name["mrf-source-discovery"]["params_schema"]
    )
    assert any(
        param["name"] == "file_probe_limit" and param["type"] == "integer"
        for param in importer_by_name["mrf-source-discovery"]["params_schema"]
    )
    assert any(
        param["name"] == "file_probe_types" and param["type"] == "text"
        for param in importer_by_name["mrf-source-discovery"]["params_schema"]
    )
    assert any(
        param["name"] == "file_probe_entity_types" and param["type"] == "text"
        for param in importer_by_name["mrf-source-discovery"]["params_schema"]
    )
    assert any(
        param["name"] == "file_probe_payer_query" and param["type"] == "text"
        for param in importer_by_name["mrf-source-discovery"]["params_schema"]
    )


def test_importer_registry_exposes_archive_and_address_params():
    importer_by_name = {entry["name"]: entry for entry in importer_registry()}

    assert any(
        param["name"] == "include_relationships" and param["type"] == "boolean"
        for param in importer_by_name["ms-drg"]["params_schema"]
    )
    assert any(
        param["name"] == "relationship_page_limit" and param["type"] == "integer"
        for param in importer_by_name["ms-drg"]["params_schema"]
    )
    assert any(
        param["name"] == "dry_run" and param["is_flag"]
        for param in importer_by_name["address-archive-v2-migrate"]["params_schema"]
    )
    assert any(
        param["name"] == "sample_limit" and param["type"] == "integer"
        for param in importer_by_name["address-archive-v2-migrate"]["params_schema"]
    )
    assert any(
        param["name"] == "source_concurrency" and param["type"] == "integer"
        for param in importer_by_name["openaddresses"]["params_schema"]
    )
    assert any(
        param["name"] == "backfill_concurrency" and param["type"] == "integer"
        for param in importer_by_name["openaddresses"]["params_schema"]
    )
    assert any(
        param["name"] == "backfill_zip_prefix_length" and param["type"] == "integer"
        for param in importer_by_name["openaddresses"]["params_schema"]
    )
    assert any(
        param["name"] == "zip_restore_concurrency" and param["type"] == "integer"
        for param in importer_by_name["openaddresses"]["params_schema"]
    )
    assert any(
        param["name"] == "zip_restore_shards" and param["type"] == "integer"
        for param in importer_by_name["openaddresses"]["params_schema"]
    )
    assert importer_by_name["openaddresses"]["family"] == "geo"
    assert any(
        param["name"] == "import_id" and param["type"] == "text"
        for param in importer_by_name["openaddresses"]["params_schema"]
    )
    assert any(
        param["name"] == "local_files" and param["multiple"]
        for param in importer_by_name["openaddresses"]["params_schema"]
    )
    assert any(
        param["name"] == "resume_stage" and param["is_flag"]
        for param in importer_by_name["openaddresses"]["params_schema"]
    )


def test_importer_capabilities_do_not_claim_pending_adapters_or_dependency_policy():
    entry_by_name = {entry["name"]: entry for entry in importer_registry()}
    for entry in entry_by_name.values():
        assert entry["depends_on"] == []
        assert entry["dependency_authority"] == "scheduler"
        if entry["schedulable"]:
            assert entry["enqueue_adapter"] == "arq_single_job"
    for name in (
        "provider-directory-admission-backfill",
        "provider-directory-selection-receipt-backfill",
        "plan-pricing-em-distance",
    ):
        assert entry_by_name[name]["schedulable"] is False
    assert "formulary-fhir" not in entry_by_name
    projection = entry_by_name["plan-pricing-em-distance"]
    assert {param["name"] for param in projection["params_schema"] if param["required"]} == {
        "plan_release_id",
        "serving_revision_id",
    }


def test_importer_registry_exposes_entity_address_params():
    importer_by_name = {entry["name"]: entry for entry in importer_registry()}

    assert any(
        param["name"] == "limit_per_source" and param["type"] == "integer"
        for param in importer_by_name["entity-address-unified"]["params_schema"]
    )
    assert any(
        param["name"] == "publish" and param["type"] == "boolean"
        for param in importer_by_name["entity-address-unified"]["params_schema"]
    )
    assert any(
        param["name"] == "serving_only_refresh" and param["type"] == "boolean"
        for param in importer_by_name["entity-address-unified"]["params_schema"]
    )
    assert any(
        param["name"] == "reuse_raw_stage" and param["type"] == "boolean"
        for param in importer_by_name["entity-address-unified"]["params_schema"]
    )
    assert any(
        param["name"] == "refresh_mode" and param["type"] == "choice"
        for param in importer_by_name["entity-address-unified"]["params_schema"]
    )
    entity_provider_directory_scope = next(
        param
        for param in importer_by_name["entity-address-unified"]["params_schema"]
        if param["name"] == "provider_directory_partial_scope"
    )
    assert entity_provider_directory_scope["type"] == "choice"
    assert entity_provider_directory_scope["choices"] == ["latest-run", "all"]
    assert any(
        param["name"] == "provider_directory_source_batch_size" and param["type"] == "integer"
        for param in importer_by_name["entity-address-unified"]["params_schema"]
    )
    assert any(
        param["name"] == "provider_directory_dataset_id" and param["type"] == "text"
        for param in importer_by_name["entity-address-unified"]["params_schema"]
    )
    entity_refresh_mode = next(
        param
        for param in importer_by_name["entity-address-unified"]["params_schema"]
        if param["name"] == "refresh_mode"
    )
    assert "full" in entity_refresh_mode["choices"]
    assert "provider-directory-partial" in entity_refresh_mode["choices"]
    assert "ptg-partial" not in entity_refresh_mode["choices"]
    assert not any(
        param["name"] == "ptg_source_key" for param in importer_by_name["entity-address-unified"]["params_schema"]
    )


def test_provider_directory_runtime_contract_preflight_passes():
    from scripts.smoke import provider_directory_runtime_contract

    report = provider_directory_runtime_contract.build_report()

    assert report["ok"] is True, report
    assert report["checks"]["provider_directory_cli"]["ok"] is True
    assert report["checks"]["coverage_audit_cli"]["ok"] is True
    assert report["checks"]["provider_directory_harness_cli"]["ok"] is True
    assert report["checks"]["importer_schema"]["ok"] is True
    assert report["checks"]["monthly_preset"]["ok"] is True
    assert report["checks"]["serving_readiness_contract"]["ok"] is True
    subset_state = report["checks"]["reviewed_subset_state_sync"]
    assert subset_state["ok"] is True
    assert subset_state["default_off"] is True
    assert subset_state["operations"] == {
        "abandon-expired-root": {
            "exit_code": 1,
            "output_matches": True,
        },
        "sync-verified-state": {
            "exit_code": 1,
            "output_matches": True,
        },
        "seal-terminal-root": {
            "exit_code": 1,
            "output_matches": True,
        },
        "seal-direct-v4-terminal-root": {
            "exit_code": 1,
            "output_matches": True,
        },
        "seal-direct-v5-http410-root": {
            "exit_code": 1,
            "output_matches": True,
        },
    }
    retirement = report["checks"]["terminal_root_retirement"]
    assert retirement == {
        "default_off": True,
        "ok": True,
        "stderr_matches": True,
        "stdout_empty": True,
    }


def test_control_wrapped_publish_importers_request_shutdown():
    facility_payload = control_imports._adapter_payload(
        control_imports._SINGLE_JOB_ADAPTERS["facility-anchors"],
        {"run_id": "run_facility", "importer": "facility-anchors", "family": "other"},
        {},
    )
    entity_payload = control_imports._adapter_payload(
        control_imports._SINGLE_JOB_ADAPTERS["entity-address-unified"],
        {"run_id": "run_entity", "importer": "entity-address-unified", "family": "provider"},
        {},
    )
    npi_payload = control_imports._adapter_payload(
        control_imports._SINGLE_JOB_ADAPTERS["npi"],
        {"run_id": "run_npi", "importer": "npi", "family": "provider"},
        {},
    )
    openaddresses_payload = control_imports._adapter_payload(
        control_imports._SINGLE_JOB_ADAPTERS["openaddresses"],
        {"run_id": "run_openaddresses", "importer": "openaddresses", "family": "provider"},
        {},
    )
    provider_directory_payload = control_imports._adapter_payload(
        control_imports._SINGLE_JOB_ADAPTERS["provider-directory-fhir"],
        {"run_id": "run_provider_directory", "importer": "provider-directory-fhir", "family": "provider"},
        {
            "import_resources": True,
            "resources": ["Location", "Practitioner"],
            "resource_limit": 100,
            "retest_results_url": "https://raw.githubusercontent.com/hltiunn/provider-directory-db/main/data/retest_results.json",
        },
    )

    assert facility_payload["run_shutdown"] is True
    assert entity_payload["run_shutdown"] is True
    assert openaddresses_payload["run_shutdown"] is True
    assert provider_directory_payload["run_shutdown"] is True
    assert provider_directory_payload["target_module"] == "process.provider_directory_fhir"
    assert provider_directory_payload["task"]["resources"] == ["Location", "Practitioner"]
    assert provider_directory_payload["task"]["resource_limit"] == 100
    assert (
        provider_directory_payload["task"]["retest_results_url"]
        == "https://raw.githubusercontent.com/hltiunn/provider-directory-db/main/data/retest_results.json"
    )
    assert npi_payload["run_shutdown"] is True
    for importer in (
        "nucc",
        "cms-doctors",
        "provider-enrichment",
        "places-zcta",
        "lodes",
        "medicare-enrollment",
        "pharmacy-economics",
    ):
        shutdown_payload_by_field = control_imports._adapter_payload(
            control_imports._SINGLE_JOB_ADAPTERS[importer],
            {"run_id": f"run_{importer}", "importer": importer},
            {},
        )
        assert shutdown_payload_by_field["run_shutdown"] is True


def test_provider_directory_adapter_scopes_retry_lineage():
    adapter = control_imports._SINGLE_JOB_ADAPTERS["provider-directory-fhir"]
    ordinary_row_map = {
        "run_id": "run_ordinary",
        "importer": "provider-directory-fhir",
        "family": "provider",
    }
    retry_row_map = {
        **ordinary_row_map,
        "run_id": "run_retry",
        "retry_of_run_id": "run_original",
        "schedule_id": "schedule_monthly",
        "subscription_id": "subscription_1",
        "source_file_import_id": "source_file_1",
        "import_id": "import_1",
    }

    ordinary_payload = control_imports._adapter_payload(adapter, ordinary_row_map, {"resource_limit": 100})
    retry_payload = control_imports._adapter_payload(
        adapter,
        retry_row_map,
        {
            "resource_limit": 100,
            "provider_directory_pagination_root_run_id": "run_root",
        },
    )

    assert ordinary_payload["task"] == {"test_mode": False, "resource_limit": 100}
    assert retry_payload["task"] == {
        "test_mode": False,
        "resource_limit": 100,
        "retry_of_run_id": "run_original",
        "provider_directory_pagination_root_run_id": "run_root",
    }


def test_mrf_discovery_adapter_scopes_retry_lineage():
    adapter = control_imports._SINGLE_JOB_ADAPTERS["mrf-source-discovery"]
    retry_payload = control_imports._adapter_payload(
        adapter,
        {
            "run_id": "run_retry",
            "importer": "mrf-source-discovery",
            "family": "mrf",
            "retry_of_run_id": "run_parent",
        },
        {
            "crawl": True,
            "mrf_discovery_root_run_id": "run_root",
        },
    )

    assert retry_payload["task"] == {
        "test_mode": False,
        "crawl": True,
        "mrf_discovery_root_run_id": "run_root",
        "retry_of_run_id": "run_parent",
    }


@pytest.mark.asyncio
async def test_retry_import_run_preserves_mrf_discovery_root(monkeypatch):
    current_run_map = {
        "run_id": "run_parent",
        "importer": "mrf-source-discovery",
        "params": {
            "crawl": True,
            "mrf_discovery_root_run_id": "run_root",
        },
    }
    created_payloads = []

    async def fake_get(_run_id):
        return current_run_map

    async def fake_create(payload):
        created_payloads.append(payload)
        return payload, True

    monkeypatch.setattr(control_imports, "get_import_run", fake_get)
    monkeypatch.setattr(control_imports, "create_import_run", fake_create)

    _child, created = await control_imports.retry_import_run("run_parent", {"triggered_by": "api"})

    assert created is True
    assert created_payloads[0]["retry_of_run_id"] == "run_parent"
    assert created_payloads[0]["params"] == {
        "crawl": True,
        "retry_of_run_id": "run_parent",
        "mrf_discovery_root_run_id": "run_root",
    }


@pytest.mark.asyncio
async def test_retry_import_run_merges_provider_directory_retry_params_into_child(monkeypatch):
    current_run_map = {
        "run_id": "run_parent",
        "importer": "provider-directory-fhir",
        "params": {"publish_artifacts": False, "resource_limit": 100},
        "schedule_id": "schedule_monthly",
        "subscription_id": "subscription_1",
        "source_file_import_id": None,
        "import_id": None,
    }
    created_payloads = []

    async def fake_get(run_id):
        assert run_id == "run_parent"
        return current_run_map

    async def fake_create(payload):
        created_payloads.append(payload)
        return payload, True

    monkeypatch.setattr(control_imports, "get_import_run", fake_get)
    monkeypatch.setattr(control_imports, "create_import_run", fake_create)

    child, created = await control_imports.retry_import_run(
        "run_parent",
        {
            "importer": "npi",
            "idempotency_key": "retry_provider_directory",
            "retry_params": {
                "retry_of_run_id": "run_parent",
                "provider_directory_pagination_root_run_id": "run_root",
                "allow_retained_pagination_reset": False,
            },
        },
    )

    assert created is True
    assert child == created_payloads[0]
    assert created_payloads == [
        {
            "importer": "provider-directory-fhir",
            "params": {
                "publish_artifacts": False,
                "resource_limit": 100,
                "retry_of_run_id": "run_parent",
                "provider_directory_pagination_root_run_id": "run_root",
                "allow_retained_pagination_reset": False,
            },
            "triggered_by": "api",
            "idempotency_key": "retry_provider_directory",
            "schedule_id": "schedule_monthly",
            "subscription_id": "subscription_1",
            "source_file_import_id": None,
            "import_id": None,
            "retry_of_run_id": "run_parent",
        }
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("value", [None, 0, 1, "false", "true"])
async def test_provider_directory_api_rejects_nonboolean_retained_reset_control(monkeypatch, value):
    monkeypatch.setattr(control_imports, "importer_names", lambda: {"provider-directory-fhir"})
    with pytest.raises(ValueError, match="allow_retained_pagination_reset_invalid"):
        await control_imports.create_import_run(
            {"importer": "provider-directory-fhir", "params": {"allow_retained_pagination_reset": value}}
        )


def test_provider_directory_retry_cannot_reenable_retained_reset():
    parent_run_map = {"importer": "provider-directory-fhir", "params": {"allow_retained_pagination_reset": False}}
    assert control_imports._retry_child_params(parent_run_map, "parent", {})["allow_retained_pagination_reset"] is False
    with pytest.raises(ValueError, match="retained_pagination_reset_cannot_be_enabled"):
        control_imports._retry_child_params(parent_run_map, "parent", {"allow_retained_pagination_reset": True})


@pytest.mark.asyncio
async def test_retry_import_run_without_retry_params_preserves_ordinary_child_params(monkeypatch):
    current_run_map = {
        "run_id": "run_parent",
        "importer": "npi",
        "params": {"test_mode": False, "resource_limit": 100},
        "schedule_id": None,
        "subscription_id": None,
        "source_file_import_id": None,
        "import_id": None,
    }
    created_payloads = []

    async def fake_get(_run_id):
        return current_run_map

    async def fake_create(payload):
        created_payloads.append(payload)
        return payload, True

    monkeypatch.setattr(control_imports, "get_import_run", fake_get)
    monkeypatch.setattr(control_imports, "create_import_run", fake_create)

    await control_imports.retry_import_run("run_parent", {"idempotency_key": "retry_ordinary"})

    assert created_payloads[0]["importer"] == "npi"
    assert created_payloads[0]["params"] == {"test_mode": False, "resource_limit": 100}


@pytest.mark.asyncio
async def test_provider_directory_retry_replaces_stale_param_lineage(monkeypatch):
    current_run_map = {
        "run_id": "run_parent",
        "importer": "provider-directory-fhir",
        "params": {
            "resource_limit": 0,
            "retry_of_run_id": "run_grandparent",
            "provider_directory_pagination_root_run_id": "run_root",
        },
        "schedule_id": None,
        "subscription_id": None,
        "source_file_import_id": None,
        "import_id": None,
    }
    created_payloads = []

    async def fake_get(_run_id):
        return current_run_map

    async def fake_create(payload):
        created_payloads.append(payload)
        return payload, True

    monkeypatch.setattr(control_imports, "get_import_run", fake_get)
    monkeypatch.setattr(control_imports, "create_import_run", fake_create)

    await control_imports.retry_import_run(
        "run_parent",
        {"idempotency_key": "retry_provider_directory_again"},
    )

    assert created_payloads[0]["params"] == {
        "resource_limit": 0,
        "retry_of_run_id": "run_parent",
        "provider_directory_pagination_root_run_id": "run_root",
    }


def test_openaddresses_adapter_preserves_parallel_load_params():
    response_by_field = control_imports._adapter_payload(
        control_imports._SINGLE_JOB_ADAPTERS["openaddresses"],
        {"run_id": "run_openaddresses", "importer": "openaddresses", "family": "provider"},
        {
            "test_mode": True,
            "source_concurrency": 8,
            "max_files": 20,
            "local_files": ["/tmp/a.geojson", "/tmp/b.geojson"],
            "import_id": "oa_dev_20260619",
            "resume_stage": True,
            "load_only": True,
            "batch_size": 10000,
            "backfill_concurrency": 4,
            "backfill_zip_prefix_length": 2,
            "zip_restore_concurrency": 6,
            "zip_restore_shards": 48,
        },
    )

    assert response_by_field["run_shutdown"] is True
    assert response_by_field["task"] == {
        "test_mode": True,
        "source_concurrency": 8,
        "max_files": 20,
        "local_files": ["/tmp/a.geojson", "/tmp/b.geojson"],
        "import_id": "oa_dev_20260619",
        "resume_stage": True,
        "load_only": True,
        "batch_size": 10000,
        "backfill_concurrency": 4,
        "backfill_zip_prefix_length": 2,
        "zip_restore_concurrency": 6,
        "zip_restore_shards": 48,
        "control_import_id": "oa_dev_20260619",
    }


def test_openaddresses_adapter_stamps_stable_default_and_retry_import_identity():
    adapter = control_imports._SINGLE_JOB_ADAPTERS["openaddresses"]
    default_payload = control_imports._adapter_payload(
        adapter,
        {"run_id": "run_openaddresses", "importer": "openaddresses", "family": "geo"},
        {},
    )
    retry_payload = control_imports._adapter_payload(
        adapter,
        {
            "run_id": "run_retry",
            "importer": "openaddresses",
            "family": "geo",
            "import_id": "run_openaddresses",
        },
        {},
    )

    assert default_payload["task"]["control_import_id"] == "run_openaddresses"
    assert retry_payload["task"]["control_import_id"] == "run_openaddresses"


@pytest.mark.asyncio
async def test_create_openaddresses_run_persists_default_import_identity(monkeypatch):
    enqueued_rows = []

    async def no_active_importer(_importer):
        return None

    async def admit(*_args, **_kwargs):
        return None

    async def enqueue(source_row):
        enqueued_rows.append(source_row)
        return {
            "status": "queued",
            "phase_detail": "enqueued",
            "heartbeat_at": source_row["heartbeat_at"],
            "progress": {"message": "queued"},
            "metrics": {},
            "error": None,
        }

    fake_database = types.SimpleNamespace(execute=AsyncMock())
    monkeypatch.setattr(control_imports, "find_earliest_active_run_by_importer", no_active_importer)
    monkeypatch.setattr(control_imports, "_admit_import_row", admit)
    monkeypatch.setattr(control_imports, "_enqueue_import_start", enqueue)
    monkeypatch.setattr(control_imports, "db", fake_database)

    created_run, created = await control_imports.create_import_run(
        {"run_id": "run_openaddresses", "importer": "openaddresses", "params": {}}
    )

    assert created is True
    assert created_run["import_id"] == "run_openaddresses"
    assert enqueued_rows[0]["import_id"] == "run_openaddresses"


def test_mrf_adapter_preserves_chunking_params():
    payload = control_imports._adapter_payload(
        control_imports._SINGLE_JOB_ADAPTERS["mrf"],
        {"run_id": "run_mrf", "importer": "mrf", "family": "pricing"},
        {
            "test_mode": True,
            "mrf_file_chunking": "all",
            "mrf_chunk_target_mb": 128,
            "ignored": "value",
        },
    )

    assert payload == {
        "test_mode": True,
        "run_id": "run_mrf",
        "mrf_file_chunking": "all",
        "mrf_chunk_target_mb": 128,
    }


@pytest.mark.asyncio
async def test_node_health_reports_degraded_when_redis_fails(monkeypatch):
    async def fake_database_check():
        return {"ok": True}

    monkeypatch.setattr(control_imports, "_database_check", fake_database_check)
    monkeypatch.setattr(control_imports, "_redis_check", lambda: {"ok": False, "error": "redis unavailable"})
    monkeypatch.setattr(
        control_imports,
        "_worker_health",
        lambda: {"arq:PTG": {"worker_class": "process.PTG", "role": "start", "running": True}},
    )
    monkeypatch.setattr(control_imports, "_queue_depths", lambda: {"arq:PTG": 0})

    payload = await control_imports.node_health()

    assert payload["status"] == "degraded"
    assert payload["checks"]["redis"] == {"ok": False, "error": "redis unavailable"}
    assert payload["failing_checks"] == ["redis"]


def test_ram_status_excludes_reserved_huge_pages_from_schedulable_memory(monkeypatch):
    meminfo = """\
MemTotal:       197461180 kB
MemAvailable:    83394928 kB
Hugetlb:         92274688 kB
"""

    monkeypatch.setattr("builtins.open", lambda *_args, **_kwargs: io.StringIO(meminfo))

    assert control_imports._ram_status() == {
        "total": 197461180 * 1024,
        "available": 83394928 * 1024,
        "schedulable": (197461180 - 92274688) * 1024,
    }


def test_ram_status_uses_sysconf_when_proc_meminfo_is_unavailable(monkeypatch):
    """Node memory remains observable on hosts without Linux procfs."""

    def unavailable_meminfo(*_args, **_kwargs):
        raise OSError("procfs unavailable")

    sysconf_value_by_key = {
        "SC_PAGE_SIZE": 4096,
        "SC_PHYS_PAGES": 1024,
    }
    monkeypatch.setattr("builtins.open", unavailable_meminfo)
    monkeypatch.setattr(
        control_imports.os,
        "sysconf",
        lambda key: sysconf_value_by_key[key],
    )

    assert control_imports._ram_status() == {
        "total": 4096 * 1024,
        "available": None,
        "schedulable": 4096 * 1024,
    }


def test_normalize_run_accepts_plain_dict(monkeypatch):
    """A plain row stays stable without unrelated live-progress evidence."""

    monkeypatch.setattr(
        control_imports,
        "read_live_progress",
        lambda _run_id: None,
    )
    run_row_map = {"run_id": "run_1", "status": "queued"}

    assert normalize_run(run_row_map) == run_row_map


@pytest.mark.asyncio
async def test_render_prometheus_metrics_includes_engine_health_and_runs(monkeypatch):
    async def fake_node_health():
        return {
            "node_id": "local_mrf",
            "status": "ok",
            "disk": {"free": 123},
            "queue_depth": {"arq:PTG": 2},
            "workers": {"arq:PTG": {"running": True}},
        }

    async def fake_active_run_counts():
        return {"running": 1}, {"ptg": 1}

    monkeypatch.setattr(api_metrics, "node_health", fake_node_health)
    monkeypatch.setattr(api_metrics, "_active_run_counts", fake_active_run_counts)

    body = await api_metrics.render_prometheus_metrics()

    assert 'hp_mrf_api_node_health{node_id="local_mrf",status="ok"} 1.000000' in body
    assert 'hp_mrf_api_active_runs_by_status{status="running"} 1.000000' in body
    assert 'hp_mrf_api_active_runs_by_importer{importer="ptg"} 1.000000' in body
    assert 'hp_mrf_api_queue_depth{queue="arq:PTG"} 2.000000' in body
    assert 'hp_mrf_api_worker_running{queue="arq:PTG"} 1.000000' in body
    assert "hp_mrf_ptg_v4_graph_hot_group_npi_bytes_total " in body
    assert "hp_mrf_ptg_v4_graph_hot_group_npi_batches_total " in body
    assert "hp_mrf_ptg_v4_graph_hot_npi_dictionary_reads_total " in body
    assert "hp_mrf_ptg_v4_provider_expansion_rate_rows_total " in body
    assert "hp_mrf_ptg_v4_provider_expansion_provider_sets_total " in body
    assert "hp_mrf_ptg_v4_provider_expansion_graph_batches_total " in body
    assert "hp_mrf_ptg_v4_provider_expansion_rejections_total " in body


def test_normalize_run_overlays_live_progress_for_any_active_importer(monkeypatch):
    monkeypatch.setattr(
        control_imports,
        "read_live_progress",
        lambda _run_id: {
            "phase": "compact in-network import",
            "pct": 42.5,
            "eta_seconds": 120,
            "estimated_finish_at": "2026-06-03T12:02:00Z",
            "updated_at": "2026-06-03T12:00:00Z",
            "message": "processing rows",
        },
    )

    result = normalize_run(
        {
            "run_id": "run_codesets",
            "importer": "code-sets",
            "status": "running",
            "progress": {"pct": 0, "message": "running"},
        }
    )

    assert result["phase_detail"] == "compact in-network import"
    assert result["progress"]["pct"] == 42.5
    assert result["progress"]["message"] == "processing rows"
    assert result["estimate"]["eta_seconds"] == 120


def test_parse_ptg_toc_preview_counts_filtered_file_entries():
    payload = {
        "toc_url": "https://example.test/index.json",
        "plan_ids": ["123"],
        "toc": {
            "reporting_entity_name": "Example Payer",
            "reporting_entity_type": "payer",
            "reporting_structure": [
                {
                    "reporting_plans": [
                        {"plan_id": "123", "plan_id_type": "ein", "plan_name": "Plan A", "plan_market_type": "group"},
                        {"plan_id": "999", "plan_id_type": "ein", "plan_name": "Plan B", "plan_market_type": "group"},
                    ],
                    "in_network_files": [{"location": "https://example.test/rates.json.gz", "description": "rates"}],
                }
            ],
        },
    }

    preview = parse_ptg_toc_preview(payload)

    assert preview["counts"]["plans"] == 1
    assert preview["counts"]["by_domain"]["in_network"] == 1
    assert any(item["source_type"] == "in-network" for item in preview["items"])


def test_parse_ptg_toc_preview_preserves_distinct_healthsparq_plan_hashes(
    monkeypatch,
):
    monkeypatch.setenv("HLTHPRT_PTG2_HASH_MODE", "checksum64")
    shared_plan_values_by_field = {
        "planId": "123456789",
        "planIdType": "ein",
        "planMarketType": "group",
    }
    source_file_values_by_field = {
        "reportingEntityName": "Example Health Administrator",
        "reportingEntityType": "Third Party Administrator_ABC123",
        "reportingPlans": [
            {
                **shared_plan_values_by_field,
                "planName": "Example Choice Plan",
            },
            {
                **shared_plan_values_by_field,
                "planName": "Example Dental Plan",
            },
        ],
        "fileSchema": "IN_NETWORK_RATES",
        "filePath": "rates/example-rates.json.gz",
    }
    preview_payload = parse_ptg_toc_preview(
        {
            "toc_url": ("https://mrf.healthsparq.com/example/prd/mrf/EXAMPLE_I/EXAMPLE/latest_metadata.json"),
            "plan_ids": ["123456789"],
            "toc": {"files": [source_file_values_by_field]},
        }
    )

    in_network_catalog_entries = [
        catalog_entry for catalog_entry in preview_payload["items"] if catalog_entry["source_type"] == "in-network"
    ]
    assert len(in_network_catalog_entries) == 1
    in_network_catalog_entry_by_field = in_network_catalog_entries[0]
    assert preview_payload["counts"]["plans"] == 2
    preview_plan_hashes = [
        plan_details_by_field["engine_plan_hash"]
        for plan_details_by_field in in_network_catalog_entry_by_field["plan_info"]
    ]
    discovery_plan_hashes = [
        plan_details_by_field["engine_plan_hash"]
        for plan_details_by_field in mrf_source_discovery._healthsparq_plan_info(source_file_values_by_field)
    ]
    assert preview_plan_hashes == discovery_plan_hashes
    assert preview_plan_hashes == ["47b9fd15cbdb7b9b", "659b1b64eddc7362"]


def test_ptg_import_file_payload_maps_contract_to_ptg_import():
    payload = control._ptg_import_file_payload(
        {
            "run_id": "run_ptg",
            "source_file_import_id": "source_file_import_1",
            "source_file_id": "file_1",
            "source_key": "example_source_a",
            "in_network_url": "https://example.com/rates.json.gz",
            "import_month": "2026-06",
            "idempotency_key": "ptg:file_1:2026-06",
        }
    )

    assert payload["run_id"] == "run_ptg"
    assert payload["importer"] == "ptg"
    assert payload["idempotency_key"] == "ptg:file_1:2026-06"
    assert payload["triggered_by"] == "source_file_import"
    assert payload["source_file_import_id"] == "source_file_import_1"
    assert payload["params"]["source_file_id"] == "file_1"
    assert payload["params"]["source_key"] == "example_source_a"
    assert payload["params"]["in_network_url"] == "https://example.com/rates.json.gz"


def test_control_auth_accepts_bearer_token(monkeypatch):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")
    request = types.SimpleNamespace(headers={"Authorization": "Bearer secret"})

    _require_control_auth(request)


def test_control_auth_rejects_missing_token(monkeypatch):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")
    request = types.SimpleNamespace(headers={})

    with pytest.raises(Forbidden):
        _require_control_auth(request)


def test_control_auth_rejects_unconfigured_token(monkeypatch):
    monkeypatch.delenv("HLTHPRT_CONTROL_API_TOKEN", raising=False)
    request = types.SimpleNamespace(headers={"Authorization": "Bearer anything"})

    with pytest.raises(Forbidden):
        _require_control_auth(request)


def test_control_error_payload_uses_contract_shape():
    request = types.SimpleNamespace(headers={"X-Request-ID": "req_control_1"}, id="fallback")
    bad_payload = control._error_payload(request, BadRequest("bad input"))
    missing_payload = control._error_payload(request, NotFound("missing run"))

    assert bad_payload["error"] == {
        "code": "invalid_request",
        "message": "bad input",
        "detail": {},
        "request_id": "req_control_1",
    }
    assert missing_payload["error"]["code"] == "not_found"
    assert missing_payload["error"]["request_id"] == "req_control_1"


@pytest.mark.asyncio
async def test_control_error_preserves_retry_headers():
    request = types.SimpleNamespace(headers={}, id="retry_request")
    error = SanicException(
        "busy; retry",
        status_code=503,
        headers={"Retry-After": "1"},
    )

    route_response = await control.control_error(request, error)

    assert route_response.status == 503
    assert route_response.headers.get("Retry-After") == "1"


@pytest.mark.asyncio
async def test_enqueue_import_start_uses_control_run_id(monkeypatch):
    calls = []

    class FakeJob:
        job_id = "job_1"

    class FakeRedis:
        async def enqueue_job(self, *args, **kwargs):
            calls.append((args, kwargs))
            return FakeJob()

    async def fake_create_pool(*_args, **_kwargs):
        return FakeRedis()

    monkeypatch.setattr("api.control_imports.create_pool", fake_create_pool)
    import_run_map = {
        "run_id": "run_control",
        "importer": "claims-pricing",
        "import_id": "202606",
        "params": {"test_mode": True},
    }

    enqueue_result_map = await _enqueue_import_start(import_run_map)

    assert enqueue_result_map["status"] == "queued"
    assert enqueue_result_map["metrics"]["queue"] == "arq:ClaimsPricing"
    args, kwargs = calls[0]
    assert args[0] == "claims_pricing_start"
    assert args[1]["run_id"] == "run_control"
    assert args[1]["test_mode"] is True
    assert kwargs["_job_id"] == "claims_start_run_control"
    assert kwargs == {"_queue_name": "arq:ClaimsPricing", "_job_id": "claims_start_run_control"}


@pytest.mark.asyncio
async def test_enqueue_import_start_enqueues_ptg_control_job(monkeypatch):
    calls = []

    class FakeJob:
        job_id = "job_ptg"

    class FakeRedis:
        async def enqueue_job(self, *args, **kwargs):
            calls.append((args, kwargs))
            return FakeJob()

    async def fake_create_pool(*_args, **_kwargs):
        return FakeRedis()

    monkeypatch.setattr("api.control_imports.create_pool", fake_create_pool)
    import_run_map = {
        "run_id": "run_ptg",
        "importer": "ptg",
        "source_file_import_id": "source_file_import_1",
        "params": {"source_key": "example_source_a", "in_network_url": "https://example.com/rates.json.gz"},
    }

    enqueue_result_map = await _enqueue_import_start(import_run_map)

    assert enqueue_result_map["status"] == "queued"
    assert enqueue_result_map["metrics"]["queue"] == "arq:PTG"
    args, kwargs = calls[0]
    assert args[0] == "ptg_control_start"
    assert args[1]["run_id"] == "run_ptg"
    assert args[1]["source_file_import_id"] == "source_file_import_1"
    assert args[1]["params"]["source_key"] == "example_source_a"
    assert kwargs["_job_id"] == "ptg_start_run_ptg"
    assert kwargs == {"_queue_name": "arq:PTG", "_job_id": "ptg_start_run_ptg"}


@pytest.mark.asyncio
async def test_enqueue_import_start_honors_ptg_lane(monkeypatch):
    calls = []

    class FakeJob:
        job_id = "job_ptg_lane"

    class FakeRedis:
        async def enqueue_job(self, *args, **kwargs):
            calls.append((args, kwargs))
            return FakeJob()

    async def fake_create_pool(*_args, **_kwargs):
        return FakeRedis()

    monkeypatch.setattr("api.control_imports.create_pool", fake_create_pool)
    import_run_map = {
        "run_id": "run_ptg_lane",
        "importer": "ptg",
        "source_file_import_id": "source_file_import_1",
        "params": {
            "source_key": "example_source_a",
            "_expected_queue": "arq:PTGSmall",
            "_expected_worker_class": "process.PTGSmall",
            "resource_class": "small",
        },
    }

    enqueue_result_map = await _enqueue_import_start(import_run_map)

    assert enqueue_result_map["status"] == "queued"
    assert enqueue_result_map["metrics"]["queue"] == "arq:PTGSmall"
    assert enqueue_result_map["metrics"]["worker_class"] == "process.PTGSmall"
    assert enqueue_result_map["metrics"]["resource_class"] == "small"
    args, kwargs = calls[0]
    assert args[0] == "ptg_control_start"
    assert args[1]["params"]["_expected_queue"] == "arq:PTGSmall"
    assert kwargs == {"_queue_name": "arq:PTGSmall", "_job_id": "ptg_start_run_ptg_lane"}


@pytest.mark.asyncio
async def test_enqueue_import_start_rejects_invalid_ptg_lane():
    import_run_map = {
        "run_id": "run_bad_ptg_lane",
        "importer": "ptg",
        "params": {"_expected_queue": "arq:NotAQueue"},
    }

    enqueue_result_map = await _enqueue_import_start(import_run_map)

    assert enqueue_result_map["status"] == "failed"
    assert enqueue_result_map["error"]["code"] == "invalid_enqueue_adapter"
    assert "unsupported PTG queue" in enqueue_result_map["error"]["message"]


@pytest.mark.asyncio
async def test_enqueue_import_start_wraps_single_job_lifecycle(monkeypatch):
    from api import nucc_source_control

    @asynccontextmanager
    async def legacy_source_action(_run_id):
        yield None

    monkeypatch.setattr(nucc_source_control, "source_action", legacy_source_action)
    calls = []

    class FakeJob:
        job_id = "nucc_start_run_nucc"

    class FakeRedis:
        async def enqueue_job(self, *args, **kwargs):
            calls.append((args, kwargs))
            return FakeJob()

    async def fake_create_pool(*_args, **_kwargs):
        return FakeRedis()

    monkeypatch.setattr("api.control_imports.create_pool", fake_create_pool)
    import_run_map = {
        "run_id": "run_nucc",
        "importer": "nucc",
        "params": {"test_mode": True},
    }

    enqueue_result_map = await _enqueue_import_start(import_run_map)

    assert enqueue_result_map["status"] == "queued"
    args, kwargs = calls[0]
    assert args[0] == "control_single_job_start"
    assert args[1]["run_id"] == "run_nucc"
    assert args[1]["target_module"] == "process.nucc"
    assert args[1]["target_function"] == "process_data"
    assert args[1]["task"] == {"test_mode": True}
    assert kwargs == {"_queue_name": "arq:NUCC", "_job_id": "nucc_start_run_nucc"}


@pytest.mark.asyncio
async def test_enqueue_import_start_wraps_direct_process_importers(monkeypatch):
    calls = []

    class FakeJob:
        job_id = "job_lodes"

    class FakeRedis:
        async def enqueue_job(self, *args, **kwargs):
            calls.append((args, kwargs))
            return FakeJob()

    async def fake_create_pool(*_args, **_kwargs):
        return FakeRedis()

    monkeypatch.setattr("api.control_imports.create_pool", fake_create_pool)
    import_run_map = {
        "run_id": "run_lodes",
        "importer": "lodes",
        "params": {"test_mode": True, "import_id": "smoke_lodes"},
    }

    enqueue_result_map = await _enqueue_import_start(import_run_map)

    assert enqueue_result_map["status"] == "queued"
    args, kwargs = calls[0]
    assert args[0] == "control_single_job_start"
    assert args[1]["run_id"] == "run_lodes"
    assert args[1]["target_module"] == "process.lodes"
    assert args[1]["target_function"] == "process_data"
    assert args[1]["task"] == {"test_mode": True, "import_id": "smoke_lodes"}
    assert kwargs == {"_queue_name": "arq:LODES", "_job_id": "lodes_start_run_lodes"}


@pytest.mark.asyncio
async def test_enqueue_import_start_wraps_kwargs_importers(monkeypatch):
    calls = []

    class FakeJob:
        job_id = "job_codes"

    class FakeRedis:
        async def enqueue_job(self, *args, **kwargs):
            calls.append((args, kwargs))
            return FakeJob()

    async def fake_create_pool(*_args, **_kwargs):
        return FakeRedis()

    monkeypatch.setattr("api.control_imports.create_pool", fake_create_pool)
    import_run_map = {
        "run_id": "run_codes",
        "importer": "clinical-reference",
        "params": {"test_mode": True, "sources": "icd10cm", "import_id": "smoke_clinical"},
    }

    enqueue_result_map = await _enqueue_import_start(import_run_map)

    assert enqueue_result_map["status"] == "queued"
    args, kwargs = calls[0]
    assert args[0] == "control_single_job_start"
    assert args[1]["run_id"] == "run_codes"
    assert args[1]["target_module"] == "process.clinical_reference"
    assert args[1]["target_function"] == "main"
    assert args[1]["call_style"] == "kwargs"
    assert args[1]["task"] == {"test_mode": True, "sources": "icd10cm", "import_id": "smoke_clinical"}
    assert kwargs == {
        "_queue_name": "arq:ClinicalReference",
        "_job_id": "clinical_reference_start_run_codes",
    }


@pytest.mark.asyncio
async def test_enqueue_import_start_wraps_ms_drg_importer(monkeypatch):
    calls = []

    class FakeJob:
        job_id = "job_ms_drg"

    class FakeRedis:
        async def enqueue_job(self, *args, **kwargs):
            calls.append((args, kwargs))
            return FakeJob()

    async def fake_create_pool(*_args, **_kwargs):
        return FakeRedis()

    monkeypatch.setattr("api.control_imports.create_pool", fake_create_pool)
    import_run_map = {
        "run_id": "run_ms_drg",
        "importer": "ms-drg",
        "params": {"test_mode": True, "include_relationships": True, "relationship_page_limit": 1},
    }

    enqueue_result_map = await _enqueue_import_start(import_run_map)

    assert enqueue_result_map["status"] == "queued"
    args, kwargs = calls[0]
    assert args[0] == "control_single_job_start"
    assert args[1]["run_id"] == "run_ms_drg"
    assert args[1]["target_module"] == "process.ms_drg"
    assert args[1]["target_function"] == "managed_main"
    assert args[1]["call_style"] == "ctx_task"
    assert args[1]["task"] == {"test_mode": True, "include_relationships": True, "relationship_page_limit": 1}
    assert kwargs == {"_queue_name": "arq:MSDRG", "_job_id": "ms_drg_start_run_ms_drg"}


@pytest.mark.asyncio
async def test_enqueue_import_start_targets_exact_npi_job(monkeypatch):
    calls = []

    class FakeJob:
        job_id = "npi_start_run_npi"

    class FakeRedis:
        async def enqueue_job(self, *args, **kwargs):
            calls.append((args, kwargs))
            return FakeJob()

    async def fake_create_pool(*_args, **_kwargs):
        return FakeRedis()

    monkeypatch.setattr("api.control_imports.create_pool", fake_create_pool)

    enqueue_result_map = await _enqueue_import_start({"run_id": "run_npi", "importer": "npi", "params": {}})

    assert enqueue_result_map["status"] == "queued"
    args, kwargs = calls[0]
    assert args[0] == "control_single_job_start"
    assert args[1]["run_id"] == "run_npi"
    assert args[1]["target_module"] == "process.npi"
    assert args[1]["target_function"] == "process_data"
    assert args[1]["run_shutdown"] is True
    assert kwargs == {
        "_queue_name": "arq:NPI",
        "_job_id": "npi_start_run_npi",
    }


@pytest.mark.asyncio
async def test_enqueue_import_start_marks_failed_on_enqueue_error(monkeypatch):
    async def fake_create_pool(*_args, **_kwargs):
        raise RuntimeError("redis unavailable")

    monkeypatch.setattr("api.control_imports.create_pool", fake_create_pool)
    import_run_map = {"run_id": "run_npi", "importer": "npi", "params": {}}

    enqueue_result_map = await _enqueue_import_start(import_run_map)

    assert enqueue_result_map["status"] == "failed"
    assert enqueue_result_map["error"]["code"] == "enqueue_failed"


@pytest.mark.asyncio
async def test_set_cancel_flag_writes_redis_key(monkeypatch):
    calls = []

    class FakeRedis:
        async def set(self, *args, **kwargs):
            calls.append((args, kwargs))

    async def fake_create_pool(*_args, **_kwargs):
        return FakeRedis()

    monkeypatch.setattr("api.control_imports.create_pool", fake_create_pool)

    result = await _set_cancel_flag("run_1")

    assert result["redis"] is True
    assert calls[0][0] == ("cancel:run_1", "1")
    assert calls[0][1]["ex"] > 0


@pytest.mark.asyncio
async def test_set_cancel_flag_reports_redis_failure(monkeypatch):
    async def fake_create_pool(*_args, **_kwargs):
        raise RuntimeError("redis down")

    monkeypatch.setattr("api.control_imports.create_pool", fake_create_pool)

    result = await _set_cancel_flag("run_1")

    assert result["redis"] is False
    assert "redis down" in result["error"]


def _serialized_arq_job(function_name, job_payload_by_name):
    return arq_serialize_job(
        function_name,
        (job_payload_by_name,),
        {},
        None,
        1,
        serializer=control_imports.serialize_job,
    )


def _install_arq_cleanup_redis(monkeypatch, raw_job_bytes):
    pipeline = Mock()
    pipeline.__aenter__ = AsyncMock(return_value=pipeline)
    pipeline.__aexit__ = AsyncMock(return_value=None)
    pipeline.watch = AsyncMock()
    pipeline.get = AsyncMock(return_value=raw_job_bytes)
    pipeline.execute = AsyncMock(return_value=[1, 4])
    fake_redis = Mock()
    fake_redis.pipeline.return_value = pipeline

    async def fake_create_pool(*_args, **_kwargs):
        return fake_redis

    monkeypatch.setattr("api.control_imports.create_pool", fake_create_pool)
    return fake_redis, pipeline


@pytest.mark.parametrize(
    (
        "importer",
        "function_name",
        "job_payload_by_name",
        "metrics_by_name",
        "queue_name",
        "job_id",
    ),
    [
        (
            "provider-directory-fhir",
            "control_single_job_start",
            {"run_id": "run_exact", "importer": "provider-directory-fhir"},
            {},
            "arq:ProviderDirectoryFHIR",
            "provider_directory_start_run_exact",
        ),
        (
            "provider-directory-fhir",
            "control_single_job_start",
            {"run_id": "run_exact", "importer": "provider-directory-fhir"},
            {"job_id": "legacy_provider_directory_job"},
            "arq:ProviderDirectoryFHIR",
            "legacy_provider_directory_job",
        ),
        (
            "nucc",
            "control_single_job_start",
            {"run_id": "run_exact", "importer": "nucc"},
            {"job_id": "legacy_job"},
            "arq:NUCC",
            "legacy_job",
        ),
        (
            "ptg",
            "ptg_control_start",
            {"run_id": "run_exact"},
            {},
            "arq:PTG",
            "ptg_start_run_exact",
        ),
    ],
)
@pytest.mark.asyncio
async def test_remove_queued_job_validates_and_atomically_removes_exact_arq_job(
    monkeypatch,
    importer,
    function_name,
    job_payload_by_name,
    metrics_by_name,
    queue_name,
    job_id,
):
    fake_redis, pipeline = _install_arq_cleanup_redis(
        monkeypatch,
        _serialized_arq_job(function_name, job_payload_by_name),
    )

    outcome_by_field = await _remove_queued_job(
        {
            "run_id": "run_exact",
            "importer": importer,
            "metrics": metrics_by_name,
        }
    )

    assert outcome_by_field == {
        "redis": True,
        "queue": queue_name,
        "job_id": job_id,
        "removed": True,
        "deleted_job_key": True,
        "deleted_keys": 4,
    }
    fake_redis.pipeline.assert_called_once_with(transaction=True)
    assert pipeline.mock_calls == [
        call.__aenter__(),
        call.watch(f"arq:job:{job_id}"),
        call.get(f"arq:job:{job_id}"),
        call.multi(),
        call.zrem(queue_name, job_id),
        call.delete(
            f"arq:job:{job_id}",
            f"arq:retry:{job_id}",
            f"arq:in-progress:{job_id}",
            f"arq:result:{job_id}",
        ),
        call.execute(),
        call.__aexit__(None, None, None),
    ]


@pytest.mark.parametrize(
    "raw_job_bytes",
    [
        _serialized_arq_job(
            "control_single_job_start",
            {"run_id": "run_exact", "importer": "different-importer"},
        ),
        arq_serialize_job(
            "control_single_job_start",
            None,
            {},
            None,
            1,
            serializer=control_imports.serialize_job,
        ),
    ],
)
@pytest.mark.asyncio
async def test_remove_queued_job_refuses_identity_mismatch_without_mutation(
    monkeypatch,
    raw_job_bytes,
):
    _, pipeline = _install_arq_cleanup_redis(
        monkeypatch,
        raw_job_bytes,
    )
    mismatch_by_field = await _remove_queued_job({"run_id": "run_exact", "importer": "provider-directory-fhir"})

    assert mismatch_by_field["identity_mismatch"] is True
    assert mismatch_by_field["removed"] is False
    pipeline.multi.assert_not_called()
    pipeline.zrem.assert_not_called()
    pipeline.delete.assert_not_called()
    pipeline.execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_remove_queued_job_refuses_watched_job_change(monkeypatch):
    _, pipeline = _install_arq_cleanup_redis(
        monkeypatch,
        _serialized_arq_job(
            "control_single_job_start",
            {"run_id": "run_exact", "importer": "provider-directory-fhir"},
        ),
    )
    pipeline.execute.side_effect = control_imports.WatchError("changed")

    outcome_by_field = await _remove_queued_job({"run_id": "run_exact", "importer": "provider-directory-fhir"})

    assert outcome_by_field["redis"] is False
    assert outcome_by_field["removed"] is False
    assert outcome_by_field["reason"] == "ARQ job changed during cleanup"


@pytest.mark.asyncio
async def test_remove_queued_job_refuses_missing_identity_without_mutation(
    monkeypatch,
):
    _, pipeline = _install_arq_cleanup_redis(monkeypatch, None)

    outcome_by_field = await _remove_queued_job({"run_id": "run_exact", "importer": "provider-directory-fhir"})

    assert outcome_by_field["identity_unavailable"] is True
    assert outcome_by_field["removed"] is False
    pipeline.multi.assert_not_called()
    pipeline.zrem.assert_not_called()
    pipeline.delete.assert_not_called()
    pipeline.execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_remove_queued_job_refuses_unresolvable_identity(monkeypatch):
    create_pool = AsyncMock()
    monkeypatch.setattr(control_imports, "create_pool", create_pool)
    monkeypatch.setattr(
        control_imports,
        "_adapter_for_import_row",
        lambda _run: {"queue": "arq:Synthetic", "function": "control_single_job_start"},
    )

    outcome_by_field = await _remove_queued_job(
        {"run_id": "run_exact", "importer": "clinical-reference", "metrics": {}}
    )

    assert outcome_by_field["identity_unavailable"] is True
    assert outcome_by_field["removed"] is False
    create_pool.assert_not_awaited()


def _load_import_run_migration():
    path = Path(__file__).resolve().parents[1] / "alembic" / "versions" / "20260610120000_add_import_run_table.py"
    spec = importlib.util.spec_from_file_location("migration_add_import_run_table", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _load_provider_directory_retry_child_migration():
    path = (
        Path(__file__).resolve().parents[1]
        / "alembic"
        / "versions"
        / "20260713235000_import_run_provider_directory_retry_child.py"
    )
    spec = importlib.util.spec_from_file_location("migration_provider_directory_retry_child", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _OpRecorder:
    def __init__(self):
        self.tables = {}
        self.indexes = {}

    def create_table(self, name, *items, schema=None):
        self.tables[name] = {
            "columns": [item for item in items if isinstance(item, sa.Column)],
            "schema": schema,
        }

    def create_index(self, name, table_name, columns, schema=None, unique=False, **kwargs):
        self.indexes[name] = {"table": table_name, "columns": columns, "schema": schema, "unique": unique, **kwargs}


def test_import_run_migration_mirrors_model(monkeypatch):
    module = _load_import_run_migration()
    assert module.revision == "20260610120000_add_import_run_table"
    assert module.down_revision == "20260319193000_extend_geo_zip_census_profile_metrics"

    monkeypatch.delenv("DB_SCHEMA", raising=False)
    recorder = _OpRecorder()
    monkeypatch.setattr(module, "op", recorder)

    module.upgrade()

    table = recorder.tables["import_run"]
    assert table["schema"] == ImportRun.__table__.schema
    assert [column.name for column in table["columns"]] == list(ImportRun.__table__.columns.keys())
    expected_model_indexes = {
        spec["name"]
        for spec in ImportRun.__my_additional_indexes__
        if spec["name"] != "import_run_code_sets_publication_idempotency_idx"
        and spec["name"]
        not in {
            "import_run_importer_active_idempotency_idx",
            "import_run_provider_directory_retry_child_idx",
            "import_run_mrf_discovery_retry_child_idx",
            "import_run_plan_pricing_idempotency_idx",
            "import_run_registry_source_check_idempotency_idx",
            "import_run_plan_pricing_retry_census_idx",
            "import_run_ptg_membership_idempotency_idx",
            "import_run_code_pricing_idempotency_idx",
            "import_run_succeeded_importer_finished_idx",
        }
    }
    assert {name for name in recorder.indexes} == expected_model_indexes | {"import_run_active_idempotency_idx"}
    idempotency_idx = recorder.indexes["import_run_active_idempotency_idx"]
    assert idempotency_idx["table"] == "import_run"
    assert idempotency_idx["unique"] is True
    assert idempotency_idx["columns"] == ["idempotency_key"]
    assert str(idempotency_idx["postgresql_where"]) == (
        "status IN ('queued', 'starting', 'running', 'finalizing', 'canceling')"
    )


def _load_membership_idempotency_migration():
    path = Path(__file__).parents[1] / "alembic" / "versions" / "20261021110000_ptg_membership_import_idempotency.py"
    spec = importlib.util.spec_from_file_location("migration_ptg_membership_idempotency", path)
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    return migration


def test_membership_idempotency_migration_mirrors_model(monkeypatch):
    migration = _load_membership_idempotency_migration()
    recorder = _OpRecorder()
    drops = []
    recorder.drop_index = lambda name, **options: drops.append((name, options))
    monkeypatch.setattr(migration, "op", recorder)
    monkeypatch.delenv("DB_SCHEMA", raising=False)
    monkeypatch.delenv("HLTHPRT_DB_SCHEMA", raising=False)
    index = next(
        spec
        for spec in ImportRun.__my_additional_indexes__
        if spec["name"] == "import_run_ptg_membership_idempotency_idx"
    )
    assert index["unique"] is True
    migration.upgrade()
    created = recorder.indexes[index["name"]]
    assert created["table"] == "import_run"
    assert created["schema"] == "mrf"
    assert created["unique"] is True
    assert created["columns"] == list(index["index_elements"])
    assert str(created["postgresql_where"]) == index["where"]
    migration.downgrade()
    assert drops == [(index["name"], {"table_name": "import_run", "schema": "mrf"})]


@pytest.mark.parametrize("mismatch", [None, "columns", "predicate", "unique"])
def test_membership_idempotency_migration_adopts_only_exact_index(monkeypatch, mismatch):
    from dataclasses import replace

    from db import migration_index_adoption

    migration = _load_membership_idempotency_migration()
    recorder = _OpRecorder()
    monkeypatch.setattr(migration, "op", recorder)
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "membership_schema")
    monkeypatch.setenv("DB_SCHEMA", "membership_schema")
    shape = migration_index_adoption._fallback_expected_index_shape(
        migration_index_adoption.IndexDefinition(
            ("importer", "idempotency_key"),
            predicate="importer = 'ptg-provider-membership-projection' AND idempotency_key IS NOT NULL",
            unique=True,
        ),
        {},
    )
    if mismatch == "columns":
        shape = replace(shape, key_columns=("idempotency_key", "importer"))
    elif mismatch == "predicate":
        shape = replace(shape, predicate="idempotency_key IS NOT NULL")
    elif mismatch == "unique":
        shape = replace(shape, unique=False)
    monkeypatch.setattr(migration_index_adoption, "_existing_index_shape", lambda *_args: shape)
    if mismatch:
        with pytest.raises(RuntimeError, match="existing_schema_index_mismatch:membership_schema"):
            migration.upgrade()
    else:
        migration.upgrade()
    assert recorder.indexes == {}


class _MigrationRows:
    def __init__(self, rows, scalar_value=None):
        self.rows = rows
        self.scalar_value = scalar_value

    def mappings(self):
        return self

    def all(self):
        return self.rows

    def scalar(self):
        return self.scalar_value


class _RetryChildMigrationRecorder:
    def __init__(self, duplicate_rows, *, table_exists=True):
        self.duplicate_rows = duplicate_rows
        self.table_exists = table_exists
        self.statements = []
        self.indexes = []

    def get_bind(self):
        return self

    def execute(self, statement, _params=None):
        self.statements.append(statement)
        if "to_regclass" in str(statement):
            table_name = "mrf.import_run" if self.table_exists else None
            return _MigrationRows([], scalar_value=table_name)
        return _MigrationRows(self.duplicate_rows)

    def create_index(self, name, table_name, columns, **kwargs):
        self.indexes.append((name, table_name, columns, kwargs))


def test_provider_directory_retry_child_index_metadata_and_migration(monkeypatch):
    module = _load_provider_directory_retry_child_migration()
    recorder = _RetryChildMigrationRecorder([])
    monkeypatch.setattr(module, "op", recorder)

    module.upgrade()

    model_index = next(
        spec
        for spec in ImportRun.__my_additional_indexes__
        if spec["name"] == "import_run_provider_directory_retry_child_idx"
    )
    assert model_index == {
        "index_elements": ("retry_of_run_id",),
        "name": "import_run_provider_directory_retry_child_idx",
        "unique": True,
        "where": "importer = 'provider-directory-fhir' AND retry_of_run_id IS NOT NULL",
    }
    assert len(recorder.indexes) == 1
    name, table_name, columns, options = recorder.indexes[0]
    assert name == model_index["name"]
    assert table_name == "import_run"
    assert columns == ["retry_of_run_id"]
    assert options["unique"] is True
    assert str(options["postgresql_where"]) == model_index["where"]
    assert "HAVING count(*) > 1" in str(recorder.statements[1])


def test_provider_directory_retry_child_migration_fails_on_duplicates(monkeypatch):
    module = _load_provider_directory_retry_child_migration()
    recorder = _RetryChildMigrationRecorder([{"retry_of_run_id": "run_parent", "child_count": 2}])
    monkeypatch.setattr(module, "op", recorder)

    with pytest.raises(RuntimeError, match=r"run_parent \(2 children\).+no data was deleted"):
        module.upgrade()

    assert recorder.indexes == []


def test_provider_directory_retry_child_migration_skips_partial_schema(monkeypatch):
    module = _load_provider_directory_retry_child_migration()
    recorder = _RetryChildMigrationRecorder([], table_exists=False)
    monkeypatch.setattr(module, "op", recorder)

    module.upgrade()

    assert recorder.indexes == []
    assert len(recorder.statements) == 1


def test_control_blueprint_registers_import_run_ensure_listener():
    listeners = [
        item for item in control.blueprint._future_listeners if item.listener is control.control_ensure_import_run_table
    ]

    assert len(listeners) == 1
    assert listeners[0].event == "before_server_start"


@pytest.mark.asyncio
async def test_control_startup_listener_runs_import_run_ensure(monkeypatch):
    calls = []

    async def fake_ensure():
        calls.append(True)

    monkeypatch.setattr(control, "ensure_import_run_table", fake_ensure)

    await control.control_ensure_import_run_table(None, None)

    assert calls == [True]


@pytest.mark.asyncio
async def test_import_run_ensure_is_memoized_and_uses_advisory_lock(monkeypatch):
    calls = []

    class FakeResult:
        @staticmethod
        def scalar():
            return 0

    class FakeConnection:
        async def execute(self, statement, params=None):
            calls.append(("execute", str(statement), params))
            return FakeResult()

        async def run_sync(self, fn, **kwargs):
            calls.append(("run_sync", fn, kwargs))

    class FakeBegin:
        async def __aenter__(self):
            return FakeConnection()

        async def __aexit__(self, *_exc):
            return False

    class FakeEngine:
        def begin(self):
            return FakeBegin()

    class FakeDb:
        engine = FakeEngine()

        async def connect(self):
            calls.append(("connect",))

    monkeypatch.setattr(control_imports._IMPORT_RUN_ENSURE_STATE, "ensured", False)
    monkeypatch.setattr(control_imports, "db", FakeDb())

    await control_imports.ensure_import_run_table()
    await control_imports.ensure_import_run_table()

    assert calls.count(("connect",)) == 1
    assert any(
        import_item[0] == "execute"
        and "pg_advisory_xact_lock" in import_item[1]
        and import_item[2] == {"lock_key": control_imports._IMPORT_RUN_ADVISORY_LOCK_KEY}
        for import_item in calls
    )
    assert len([import_item for import_item in calls if import_item[0] == "run_sync"]) == 1


@pytest.mark.asyncio
async def test_worker_db_startup_only_connects_database(monkeypatch):
    calls = []

    async def fake_init(_db):
        calls.append("init")

    async def fail_ensure():
        raise AssertionError("workers must not run schema DDL")

    monkeypatch.setattr(process_utils, "my_init_db", fake_init)
    monkeypatch.setattr(control_imports, "ensure_import_run_table", fail_ensure)

    await process_utils.db_startup({})

    assert calls == ["init"]


@pytest.mark.asyncio
async def test_import_run_request_paths_do_not_run_ddl(monkeypatch):
    async def fail_ensure():
        raise AssertionError("ensure_import_run_table must not run on the request path")

    class FakeScalars:
        def all(self):
            return []

    class FakeResult:
        def scalars(self):
            return FakeScalars()

        def scalar_one_or_none(self):
            return None

    class FakeDb:
        @asynccontextmanager
        async def acquire(self):
            connection = types.SimpleNamespace(
                scalar=AsyncMock(return_value=None),
                all=AsyncMock(return_value=[]),
                status=AsyncMock(return_value=None),
            )
            yield connection

        async def execute(self, _statement):
            return FakeResult()

    async def fake_enqueue(source_row):
        return {
            "status": "queued",
            "phase_detail": "enqueued",
            "heartbeat_at": source_row["heartbeat_at"],
            "progress": {"message": "queued"},
            "metrics": {"enqueue_adapter": "arq_single_job", "queue": "arq:NPI"},
            "error": None,
        }

    monkeypatch.setattr(control_imports, "ensure_import_run_table", fail_ensure)
    monkeypatch.setattr(control_imports, "db", FakeDb())
    monkeypatch.setattr(control_imports, "_enqueue_import_start", fake_enqueue)

    assert await control_imports.list_import_runs() == []
    assert await control_imports.get_import_run("run_missing") is None
    assert await control_imports.find_active_run_by_idempotency_key("npi", "idem-1") is None
    source_row, created = await control_imports.create_import_run(
        {"importer": "npi", "params": {}, "idempotency_key": "idem-1"}
    )
    assert created is True
    assert source_row["status"] == "queued"


@pytest.mark.asyncio
async def test_get_import_run_projects_durable_allowed_amount_blank(monkeypatch):
    durable_run = types.SimpleNamespace(
        run_id="run_blank_neutral",
        engine="healthcare-mrf-api",
        node_id="node_neutral",
        importer="ptg",
        status="failed",
        params={"source_file_import_id": "source_import_neutral"},
        metrics={"queue": "arq:PTGSmall"},
        error={
            "code": "ptg_import_failed",
            "message": ALLOWED_AMOUNT_BLANK_ERROR,
        },
        source_file_import_id="source_import_neutral",
        import_id="source_import_neutral",
    )

    class QueryResult:
        def scalar_one_or_none(self):
            return durable_run

    monkeypatch.setattr(
        control_imports,
        "db",
        types.SimpleNamespace(execute=AsyncMock(return_value=QueryResult())),
    )
    projection = AsyncMock(
        return_value={
            "status": "blank",
            "source_key": "ptg_source_neutral",
            "file_domains": ["allowed_amounts"],
            "allowed_amount_evidence": False,
        }
    )
    monkeypatch.setattr(
        control_imports,
        "_allowed_amount_blank_terminal_metrics",
        projection,
    )

    public_run = await control_imports.get_import_run("run_blank_neutral")

    assert public_run["status"] == "failed"
    assert public_run["metrics"] == {
        "queue": "arq:PTGSmall",
        "status": "blank",
        "file_domains": ["allowed_amounts"],
        "allowed_amount_evidence": False,
    }
    assert "source_key" not in public_run["metrics"]
    projection.assert_awaited_once_with(durable_run, public_run)


@pytest.mark.asyncio
async def test_allowed_amount_blank_projection_loads_exact_inner_rows(monkeypatch):
    from tests.ptg_blank_terminal_support import (
        blank_ordinary_result,
    )

    state = blank_ordinary_result(monkeypatch)

    class Result:
        def __init__(self, value):
            self.value = value

        def scalar_one_or_none(self):
            return self.value

    execute = AsyncMock(
        side_effect=(
            Result(state["engine_run"]),
            Result(state["engine_snapshot"]),
        )
    )
    monkeypatch.setattr(
        control_imports,
        "db",
        types.SimpleNamespace(execute=execute),
    )

    metrics = await control_imports._allowed_amount_blank_terminal_metrics(
        state["run"],
        normalize_run(state["run"]),
    )

    assert metrics is not None
    assert metrics["status"] == "blank"
    assert metrics["snapshot_status"] == "failed"
    assert execute.await_count == 2
    query_params = [call.args[0].compile().params for call in execute.await_args_list]
    assert query_params[0]["import_run_id_1"] == (f"ptg2:{state['run'].source_file_import_id}")
    assert query_params[1]["snapshot_id_1"] == (state["engine_snapshot"].snapshot_id)


def test_normalize_triggered_by_bounds_database_value():
    assert control_imports._normalize_triggered_by("") == "api"
    assert (
        control_imports._normalize_triggered_by("batch-retry-after-read-deadline-deploy")
        == "batch-retry-after-read-deadline"
    )
    assert len(control_imports._normalize_triggered_by("x" * 100)) == control_imports.MAX_TRIGGERED_BY_LENGTH


@pytest.mark.asyncio
async def test_list_import_runs_page_returns_next_cursor(monkeypatch):
    now = control_imports.utc_now()
    source_rows = [
        types.SimpleNamespace(
            run_id=f"run_{idx}",
            engine="healthcare-mrf-api",
            node_id="node_a",
            importer="ptg",
            family="ptg",
            status="succeeded",
            phase_detail="done",
            params={},
            idempotency_key=None,
            triggered_by="api",
            schedule_id=None,
            subscription_id=None,
            source_file_import_id=None,
            created_at=now - control_imports.dt.timedelta(minutes=idx),
            started_at=None,
            finished_at=None,
            heartbeat_at=now - control_imports.dt.timedelta(minutes=idx),
            progress={},
            metrics={},
            error=None,
            snapshot_id=None,
            import_id=None,
            retry_of_run_id=None,
        )
        for idx in range(3)
    ]

    class FakeScalars:
        def all(self):
            return source_rows

    class FakeResult:
        def scalars(self):
            return FakeScalars()

    class FakeDb:
        async def execute(self, _statement):
            return FakeResult()

    monkeypatch.setattr(control_imports, "db", FakeDb())

    page = await control_imports.list_import_runs_page(limit=2)
    cursor_created_at, cursor_run_id = control_imports._decode_import_run_cursor(page["next_cursor"])

    assert [import_item["run_id"] for import_item in page["items"]] == ["run_0", "run_1"]
    assert cursor_run_id == "run_1"
    assert cursor_created_at == source_rows[1].created_at


@pytest.mark.asyncio
async def test_list_import_runs_page_filters_retry_parent(monkeypatch):
    statements = []

    class FakeScalars:
        def all(self):
            return []

    class FakeResult:
        def scalars(self):
            return FakeScalars()

    class FakeDb:
        @asynccontextmanager
        async def acquire(self):
            connection = types.SimpleNamespace(
                scalar=AsyncMock(return_value=None),
                all=AsyncMock(return_value=[]),
                status=AsyncMock(side_effect=lambda statement: statements.append(statement)),
            )
            yield connection

        async def execute(self, statement):
            statements.append(statement)
            return FakeResult()

    monkeypatch.setattr(control_imports, "db", FakeDb())

    page = await control_imports.list_import_runs_page(
        importer="provider-directory-fhir",
        retry_of_run_id="run_parent",
        limit=2,
    )

    assert page == {"items": [], "next_cursor": None}
    compiled_params = statements[0].compile().params
    assert compiled_params["importer_1"] == "provider-directory-fhir"
    assert compiled_params["retry_of_run_id_1"] == "run_parent"


@pytest.mark.asyncio
async def test_create_import_run_persists_enqueued_state(monkeypatch):
    statements = []

    class FakeDb:
        @asynccontextmanager
        async def acquire(self):
            connection = types.SimpleNamespace(
                scalar=AsyncMock(return_value=None),
                all=AsyncMock(return_value=[]),
                status=AsyncMock(side_effect=lambda statement: statements.append(statement)),
            )
            yield connection

        async def execute(self, statement):
            statements.append(statement)

    async def fake_find(_importer, _idempotency_key):
        return None

    async def fake_find_importer(_importer):
        return None

    async def fake_enqueue(source_row):
        return {
            "status": "queued",
            "phase_detail": "enqueued",
            "heartbeat_at": source_row["heartbeat_at"],
            "progress": {"message": "queued"},
            "metrics": {"enqueue_adapter": "arq_single_job", "queue": "arq:NPI"},
            "error": None,
        }

    monkeypatch.setattr(control_imports, "db", FakeDb())
    monkeypatch.setattr(control_imports, "find_active_run_by_idempotency_key", fake_find)
    monkeypatch.setattr(control_imports, "find_earliest_active_run_by_importer", fake_find_importer)
    monkeypatch.setattr(control_imports, "_enqueue_import_start", fake_enqueue)

    source_row, created = await create_import_run(
        {
            "run_id": "run_create",
            "importer": "npi",
            "params": {},
            "idempotency_key": "idem-1",
        }
    )

    assert created is True
    assert source_row["run_id"] == "run_create"
    assert source_row["phase_detail"] == "enqueued"
    assert source_row["metrics"]["queue"] == "arq:NPI"
    assert len(statements) == 2


@pytest.mark.asyncio
async def test_create_import_run_returns_active_run_after_integrity_race(monkeypatch):
    lookup_count_by_kind = {"find": 0}
    active_run_map = {"run_id": "run_existing", "status": "queued"}

    class FakeDb:
        @asynccontextmanager
        async def acquire(self):
            connection = types.SimpleNamespace(
                scalar=AsyncMock(return_value=None),
                all=AsyncMock(return_value=[]),
                status=AsyncMock(
                    side_effect=IntegrityError(
                        "insert",
                        {},
                        Exception("duplicate"),
                    )
                ),
            )
            yield connection

        async def execute(self, _statement):
            raise IntegrityError("insert", {}, Exception("duplicate"))

    async def fake_find(_importer, _idempotency_key):
        lookup_count_by_kind["find"] += 1
        return None if lookup_count_by_kind["find"] == 1 else active_run_map

    async def fake_find_importer(_importer):
        return None

    monkeypatch.setattr(control_imports, "db", FakeDb())
    monkeypatch.setattr(control_imports, "find_active_run_by_idempotency_key", fake_find)
    monkeypatch.setattr(control_imports, "find_earliest_active_run_by_importer", fake_find_importer)

    created_run_map, created = await create_import_run(
        {
            "run_id": "run_duplicate",
            "importer": "npi",
            "idempotency_key": "idem-race",
        }
    )

    assert created is False
    assert created_run_map == active_run_map


@pytest.mark.asyncio
async def test_create_import_run_returns_active_same_importer_run(monkeypatch):
    active_run_map = {
        "run_id": "run_active_npi",
        "status": "running",
        "importer": "npi",
    }

    async def fake_find_idem(_importer, _idempotency_key):
        return None

    async def fake_find_importer(_importer):
        return active_run_map

    async def fail_enqueue(_row):
        raise AssertionError("enqueue should not run when importer already has an active run")

    monkeypatch.setattr(control_imports, "find_active_run_by_idempotency_key", fake_find_idem)
    monkeypatch.setattr(control_imports, "find_earliest_active_run_by_importer", fake_find_importer)
    monkeypatch.setattr(control_imports, "_enqueue_import_start", fail_enqueue)

    created_run_map, created = await create_import_run({"run_id": "run_duplicate_npi", "importer": "npi"})

    assert created is False
    assert created_run_map == active_run_map


@pytest.mark.asyncio
@pytest.mark.parametrize("test_parameter", ["test", "test_mode"])
async def test_create_npi_import_rejects_live_queue_test_mode(test_parameter):
    with pytest.raises(ValueError, match="isolated database"):
        await create_import_run(
            {
                "run_id": "run_npi_test_rejected",
                "importer": "npi",
                "params": {test_parameter: True},
            }
        )


class _ParallelPTGConnection:
    def __init__(self, harness):
        self.harness = harness

    async def scalar(self, *_args, **_kwargs):
        return 1

    async def status(self, statement):
        self.harness.statements.append(statement)

    async def all(self, *_args, **_kwargs):
        return []


class _ParallelPTGRunHarness:
    def __init__(self):
        self.statements = []
        self.importer_checks = []

    @asynccontextmanager
    async def acquire(self):
        yield _ParallelPTGConnection(self)

    async def execute(self, statement):
        self.statements.append(statement)

    async def no_idempotent_run(self, _importer, _idempotency_key):
        return None

    async def reject_importer_singleton(self, importer):
        self.importer_checks.append(importer)
        raise AssertionError("source-file PTG runs should not use the importer-wide singleton")

    async def enqueue(self, source_row):
        return {
            "status": "queued",
            "phase_detail": "enqueued",
            "heartbeat_at": source_row["heartbeat_at"],
            "progress": {"message": "queued"},
            "metrics": {"enqueue_adapter": "arq_single_job", "queue": "arq:PTG"},
            "error": None,
        }

    async def bind(self, _connection, _params_by_name):
        return None

    async def no_active_idempotency(
        self,
        _connection,
        _importer,
        _idempotency_key,
    ):
        return None


@pytest.mark.asyncio
async def test_create_import_run_allows_parallel_source_file_ptg(monkeypatch):
    """Source-file PTG admission bypasses only the importer-wide singleton."""

    harness = _ParallelPTGRunHarness()
    monkeypatch.setattr(control_imports, "db", harness)
    monkeypatch.setattr(
        control_imports,
        "find_active_run_by_idempotency_key",
        harness.no_idempotent_run,
    )
    monkeypatch.setattr(
        control_imports,
        "find_earliest_active_run_by_importer",
        harness.reject_importer_singleton,
    )
    monkeypatch.setattr(
        control_imports,
        "_enqueue_import_start",
        harness.enqueue,
    )
    monkeypatch.setattr(
        control_imports,
        "insert_or_compare_frozen_binding",
        harness.bind,
    )
    monkeypatch.setattr(
        control_imports,
        "_active_idempotency_run",
        harness.no_active_idempotency,
    )

    source_row, created = await create_import_run(
        {
            "run_id": "run_ptg_source_file",
            "importer": "ptg",
            "idempotency_key": "source-file-1",
            "source_file_import_id": "source-file-1",
        }
    )

    assert created is True
    assert source_row["run_id"] == "run_ptg_source_file"
    assert source_row["metrics"]["queue"] == "arq:PTG"
    assert source_row["source_file_import_id"] == "source-file-1"
    assert harness.importer_checks == []
    assert len(harness.statements) == 4
    rendered_statements = [str(statement) for statement in harness.statements]
    assert "guard_ptg_source_attempt" in rendered_statements[0]
    assert "INSERT INTO mrf.import_run" in rendered_statements[1]
    assert "ptg_source_attempt_event" in rendered_statements[2]


@pytest.mark.asyncio
async def test_create_import_run_serializes_unsourced_ptg(monkeypatch):
    active_run_map = {
        "run_id": "run_active_ptg",
        "status": "running",
        "importer": "ptg",
    }

    async def fake_find_idem(_importer, _idempotency_key):
        return None

    async def fake_find_importer(_importer):
        return active_run_map

    async def fail_enqueue(_row):
        raise AssertionError("enqueue should not run for unsourced PTG while PTG is active")

    monkeypatch.setattr(control_imports, "find_active_run_by_idempotency_key", fake_find_idem)
    monkeypatch.setattr(control_imports, "find_earliest_active_run_by_importer", fake_find_importer)
    monkeypatch.setattr(control_imports, "_enqueue_import_start", fail_enqueue)

    created_run_map, created = await create_import_run(
        {
            "run_id": "run_duplicate_ptg",
            "importer": "ptg",
            "idempotency_key": "manual-ptg",
            "params": {"import_id": "20260801"},
        }
    )

    assert created is False
    assert created_run_map == active_run_map


def _provider_directory_acquisition_params(source_id, endpoint_scope, **overrides):
    params_by_name = {
        "import_resources": True,
        "source_ids": [source_id],
        "source_concurrency": 1,
        "provider_directory_endpoint_scope": endpoint_scope,
        "stale_cleanup": False,
        "publish_artifacts": False,
        "publish_after_acquisition": False,
        "publish_corroboration": False,
    }
    params_by_name.update(overrides)
    return params_by_name


def _provider_directory_artifact_params(source_id, **overrides):
    params_by_name = {
        "publish_artifacts_only": True,
        "source_ids": [source_id],
        "import_resources": False,
        "canonical_backfill_only": False,
        "contact_backfill_only": False,
        "seed_only": False,
        "stale_cleanup": False,
        "publish_after_acquisition": False,
        "publish_artifacts": False,
    }
    params_by_name.update(overrides)
    return params_by_name


def _provider_directory_seed_params(*source_ids, **overrides):
    params_by_name = {
        "seed_only": True,
        "source_ids": list(source_ids),
        "import_resources": False,
        "canonical_backfill_only": False,
        "contact_backfill_only": False,
        "dataset_rehydrate_only": False,
        "publish_artifacts_only": False,
        "publish_artifacts": False,
        "publish_after_acquisition": False,
        "publish_corroboration": False,
        "full_refresh": False,
        "stale_cleanup": False,
        "refresh_preset": None,
    }
    params_by_name.update(overrides)
    return params_by_name


def _provider_directory_recovery_params(source_id, **overrides):
    return {
        "provider_directory_serving_operation": "recover",
        "provider_directory_serving_generation": "63c32ca4-f9c5-5395-9886-f075f7c0ccda",
        "source_ids": [source_id],
        **overrides,
    }


def _provider_directory_active_run(run_id, source_id, endpoint_scope):
    return {
        "run_id": run_id,
        "status": "running",
        "importer": "provider-directory-fhir",
        "params": _provider_directory_acquisition_params(source_id, endpoint_scope),
    }


def _provider_directory_artifact_run(run_id, source_id):
    return {
        "run_id": run_id,
        "status": "running",
        "importer": "provider-directory-fhir",
        "params": _provider_directory_artifact_params(source_id),
    }


def _provider_directory_seed_run(run_id, *source_ids):
    return {
        "run_id": run_id,
        "status": "running",
        "importer": "provider-directory-fhir",
        "params": _provider_directory_seed_params(*source_ids),
    }


def _legacy_provider_directory_active_run(run_id, source_id, endpoint_scope):
    active_run = _provider_directory_active_run(run_id, source_id, endpoint_scope)
    active_run["params"].pop("provider_directory_endpoint_scope")
    active_run["metrics"] = {"active_source_groups": [{"api_base": endpoint_scope}]}
    return active_run


class _ProviderAdmissionDb:
    def __init__(self, query_rows=None):
        self.events = []
        self.committed = False
        self.query_rows = list(query_rows or [])

    @asynccontextmanager
    async def acquire(self):
        self.events.append(("acquire",))
        try:
            yield self
        finally:
            self.committed = True
            self.events.append(("commit",))

    async def scalar(self, statement, **params):
        self.events.append(("scalar", statement, params))

    async def status(self, statement):
        self.events.append(("status", statement))
        return 1

    async def all(self, statement):
        self.events.append(("all", statement))
        return self.query_rows

    async def execute(self, statement):
        self.events.append(("execute", statement))


class _ConcurrentProviderAdmissionDb(_ProviderAdmissionDb):
    def __init__(self):
        super().__init__()
        self.admission_lock = asyncio.Lock()
        self.retry_child_by_parent = {}

    @asynccontextmanager
    async def acquire(self):
        async with self.admission_lock:
            self.events.append(("acquire",))
            try:
                yield self
            finally:
                self.events.append(("commit",))

    async def status(self, statement):
        row_map = dict(statement.compile().params)
        self.retry_child_by_parent[row_map["retry_of_run_id"]] = row_map
        return await super().status(statement)


class _ConcurrentNpiAdmissionDb(_ProviderAdmissionDb):
    def __init__(self):
        super().__init__()
        self.admission_lock = asyncio.Lock()

    @asynccontextmanager
    async def acquire(self):
        async with self.admission_lock:
            self.events.append(("acquire",))
            try:
                yield self
            finally:
                self.events.append(("commit",))


class _BlockingProviderEnqueue:
    def __init__(self):
        self.started = asyncio.Event()
        self.finish = asyncio.Event()
        self.calls = []

    async def __call__(self, row):
        self.calls.append(row["run_id"])
        self.started.set()
        await self.finish.wait()
        return {
            "status": "queued",
            "phase_detail": "enqueued",
            "heartbeat_at": row["heartbeat_at"],
            "progress": {"message": "queued"},
            "metrics": {"queue": "arq:ProviderDirectoryFHIR"},
            "error": None,
        }


def _provider_retry_request(run_id, lineage="outer"):
    request_payload_map = {
        "run_id": run_id,
        "importer": "provider-directory-fhir",
    }
    if lineage in {"outer", "both"}:
        request_payload_map["retry_of_run_id"] = "run_parent"
    if lineage in {"nested", "both"}:
        request_payload_map["params"] = {"retry_of_run_id": "run_parent"}
    return request_payload_map


def _install_provider_admission_stubs(monkeypatch, active_runs, *, idempotency_run=None, active_address_runs=()):
    database = _ProviderAdmissionDb()

    async def active_idempotency(connection, importer, _idempotency_key):
        assert connection is database
        assert importer == "provider-directory-fhir"
        return idempotency_run

    async def active_importers(connection, importer):
        assert connection is database
        return {"provider-directory-fhir": active_runs, "entity-address-unified": list(active_address_runs)}[importer]

    monkeypatch.setattr(control_imports, "db", database)
    monkeypatch.setattr(control_imports, "_active_idempotency_run", active_idempotency)
    monkeypatch.setattr(control_imports, "_active_importer_runs", active_importers)
    return database


@pytest.mark.asyncio
async def test_concurrent_npi_admission_converges_on_one_active_run(monkeypatch):
    """Converge concurrent NPI requests on the first admitted active run."""

    database = _ConcurrentNpiAdmissionDb()
    admitted_runs_by_id: dict[str, dict] = {}

    async def no_idempotency_run(_connection, importer, _idempotency_key):
        assert importer == "npi"
        return None

    async def active_npi_runs(connection, importer):
        assert connection is database
        assert importer == "npi"
        return list(admitted_runs_by_id.values())

    original_status = database.status

    async def insert_run(statement):
        values_by_name = dict(statement.compile().params)
        admitted_runs_by_id[str(values_by_name["run_id"])] = values_by_name
        return await original_status(statement)

    monkeypatch.setattr(database, "status", insert_run)
    monkeypatch.setattr(control_imports, "db", database)
    monkeypatch.setattr(
        control_imports,
        "_active_idempotency_run",
        no_idempotency_run,
    )
    monkeypatch.setattr(control_imports, "_active_importer_runs", active_npi_runs)
    first_run_by_name = {
        "run_id": "run_npi_one",
        "importer": "npi",
        "status": "queued",
    }
    second_run_by_name = {
        "run_id": "run_npi_two",
        "importer": "npi",
        "status": "queued",
    }

    first_result, second_result = await asyncio.gather(
        control_imports._admit_npi_import_run(first_run_by_name),
        control_imports._admit_npi_import_run(second_run_by_name),
    )

    assert first_result is None
    assert second_result is not None
    assert second_result["run_id"] == "run_npi_one"
    assert [event[0] for event in database.events].count("status") == 1
    lock_events = [event for event in database.events if event[0] == "scalar"]
    assert len(lock_events) == 2
    assert all("pg_advisory_xact_lock" in str(event[1]) for event in lock_events)
    assert all(event[2] == {"lock_key": control_imports._NPI_ADMISSION_LOCK_KEY} for event in lock_events)


@pytest.mark.parametrize(
    "artifact_options",
    [
        {},
        {"publish_artifacts_targets": "address_archive,entity_address"},
        {"publish_corroboration": True},
        {"publish_corroboration": False},
    ],
)
def test_fhir_scoped_artifact_classifier(artifact_options):
    params_by_name = _provider_directory_artifact_params("pdfhir_artifact", **artifact_options)

    operation_kind, source_ids, endpoint_scope = control_imports._provider_directory_operation(params_by_name)

    assert operation_kind == control_imports._PROVIDER_DIRECTORY_SCOPED_ARTIFACT
    assert source_ids == frozenset({"pdfhir_artifact"})
    assert endpoint_scope is None


@pytest.mark.parametrize(
    "relation_targets",
    [
        "dataset_network_plan",
        "dataset_affiliation_organization",
        "dataset_network_plan,dataset_affiliation_organization",
        " dataset_affiliation_organization , dataset_network_plan ",
    ],
)
@pytest.mark.parametrize("publish_corroboration", [None, False])
def test_fhir_source_local_relation_artifact_classifier(
    relation_targets,
    publish_corroboration,
):
    params_by_name = _provider_directory_artifact_params(
        "pdfhir_summary",
        publish_artifacts_targets=relation_targets,
        publish_corroboration=publish_corroboration,
    )

    operation_kind, source_ids, endpoint_scope = control_imports._provider_directory_operation(params_by_name)

    assert operation_kind == (control_imports._PROVIDER_DIRECTORY_SCOPED_RELATION_ARTIFACT)
    assert source_ids == frozenset({"pdfhir_summary"})
    assert endpoint_scope is None


@pytest.mark.parametrize(
    "unsafe_overrides",
    [
        {"publish_artifacts_targets": ""},
        {"publish_artifacts_targets": ","},
        {"publish_artifacts_targets": "dataset_network_plan,"},
        {"publish_artifacts_targets": ("dataset_network_plan,dataset_network_plan")},
        {"publish_artifacts_targets": "network_catalog"},
        {"publish_artifacts_targets": ["dataset_network_plan"]},
        {
            "publish_artifacts_targets": "dataset_network_plan",
            "publish_corroboration": True,
        },
        {
            "publish_artifacts_targets": "dataset_network_plan",
            "publish_corroboration": "false",
        },
        {
            "publish_artifacts_targets": "dataset_network_plan",
            "publish_corroboration": 0,
        },
    ],
)
def test_fhir_relation_artifact_classifier_fails_closed(unsafe_overrides):
    params_by_name = _provider_directory_artifact_params(
        "pdfhir_summary",
        **unsafe_overrides,
    )

    operation_kind, source_ids, endpoint_scope = control_imports._provider_directory_operation(params_by_name)

    assert operation_kind == control_imports._PROVIDER_DIRECTORY_SCOPED_ARTIFACT
    assert source_ids == frozenset({"pdfhir_summary"})
    assert endpoint_scope is None


@pytest.mark.parametrize(
    "unsafe_override",
    [
        {"source_ids": None},
        {"source_ids": []},
        {"source_ids": [""]},
        {"source_ids": ["pdfhir_one", "pdfhir_one"]},
        {"source_ids": [123]},
        {"import_resources": True},
        {"canonical_backfill_only": True},
        {"contact_backfill_only": True},
        {"refresh_preset": "monthly-full"},
        {"seed_only": True},
        {"stale_cleanup": True},
        {"publish_after_acquisition": True},
        {"publish_artifacts": True},
    ],
)
@pytest.mark.parametrize(
    "artifact_options",
    [{}, {"publish_artifacts_targets": "dataset_network_plan"}],
)
def test_fhir_exclusive_artifact_classifier(unsafe_override, artifact_options):
    params_by_name = _provider_directory_artifact_params(
        "pdfhir_artifact",
        **artifact_options,
        **unsafe_override,
    )

    operation_kind, _, _ = control_imports._provider_directory_operation(params_by_name)

    assert operation_kind == control_imports._PROVIDER_DIRECTORY_EXCLUSIVE


def test_fhir_scoped_seed_classifier():
    params_by_name = _provider_directory_seed_params("pdfhir_devoted", "pdfhir_simpra")

    operation_kind, source_ids, endpoint_scope = control_imports._provider_directory_operation(params_by_name)

    assert operation_kind == control_imports._PROVIDER_DIRECTORY_SCOPED_SEED
    assert source_ids == frozenset({"pdfhir_devoted", "pdfhir_simpra"})
    assert endpoint_scope is None


@pytest.mark.parametrize(
    "unsafe_override",
    [
        {"source_ids": None},
        {"source_ids": []},
        {"source_ids": [""]},
        {"source_ids": ["pdfhir_one", "pdfhir_one"]},
        {"source_ids": [123]},
        {"import_resources": True},
        {"canonical_backfill_only": True},
        {"contact_backfill_only": True},
        {"dataset_rehydrate_only": True},
        {"publish_artifacts_only": True},
        {"publish_artifacts": True},
        {"publish_after_acquisition": True},
        {"publish_corroboration": True},
        {"full_refresh": True},
        {"stale_cleanup": True},
        {"refresh_preset": "monthly-full"},
        {"preset": "monthly-full"},
    ],
)
def test_fhir_exclusive_seed_classifier(unsafe_override):
    params_by_name = _provider_directory_seed_params("pdfhir_seed", **unsafe_override)

    operation_kind, _, _ = control_imports._provider_directory_operation(params_by_name)

    assert operation_kind == control_imports._PROVIDER_DIRECTORY_EXCLUSIVE


def test_fhir_scoped_seed_conflicts_only_with_overlapping_or_exclusive_work():
    acquisition_run = _provider_directory_active_run(
        "run_aetna",
        "pdfhir_aetna",
        "https://v2-api.aetna.com/fhir/providerdirectory",
    )
    seed_run = _provider_directory_seed_run("run_seed", "pdfhir_devoted", "pdfhir_simpra")
    artifact_run = _provider_directory_artifact_run("run_artifact", "pdfhir_artifact")
    second_seed_run = _provider_directory_seed_run("run_second_seed", "pdfhir_other")
    verified_seed = _provider_directory_seed_params(
        "pdfhir_devoted",
        "pdfhir_simpra",
        "pdfhir_san_bernardino",
        "pdfhir_san_mateo",
    )
    overlapping_seed = _provider_directory_seed_params("pdfhir_aetna")
    artifact_seed = _provider_directory_seed_params("pdfhir_artifact")
    other_seed = _provider_directory_seed_params("pdfhir_second_other")
    disjoint_acquisition = _provider_directory_acquisition_params(
        "pdfhir_aetna",
        "https://v2-api.aetna.com/fhir/providerdirectory",
    )
    overlapping_acquisition = _provider_directory_acquisition_params(
        "pdfhir_devoted",
        "https://api.devoted.com/fhir/provider-directory",
    )
    exclusive_run = _provider_directory_seed_run("run_exclusive", "pdfhir_other")
    exclusive_run["params"]["source_ids"] = []

    assert control_imports._provider_directory_blocking_run(verified_seed, [acquisition_run]) is None
    assert control_imports._provider_directory_blocking_run(overlapping_seed, [acquisition_run]) == acquisition_run
    assert control_imports._provider_directory_blocking_run(other_seed, [artifact_run]) is None
    assert control_imports._provider_directory_blocking_run(artifact_seed, [artifact_run]) == artifact_run
    assert control_imports._provider_directory_blocking_run(other_seed, [second_seed_run]) is None
    assert (
        control_imports._provider_directory_blocking_run(
            _provider_directory_seed_params("pdfhir_other"),
            [second_seed_run],
        )
        == second_seed_run
    )
    assert control_imports._provider_directory_blocking_run(disjoint_acquisition, [seed_run]) is None
    assert control_imports._provider_directory_blocking_run(overlapping_acquisition, [seed_run]) == seed_run
    assert control_imports._provider_directory_blocking_run(verified_seed, [exclusive_run]) == exclusive_run


def test_fhir_artifact_separate_capacity(monkeypatch):
    monkeypatch.setenv("HLTHPRT_PROVIDER_DIRECTORY_MAX_ACTIVE", "2")
    first_acquisition = _provider_directory_active_run(
        "run_one",
        "pdfhir_one",
        "https://one.example.org/fhir",
    )
    second_acquisition = _provider_directory_active_run(
        "run_two",
        "pdfhir_two",
        "https://two.example.org/fhir",
    )
    artifact_run = _provider_directory_artifact_run("run_artifact", "pdfhir_artifact")

    artifact_blocker = control_imports._provider_directory_blocking_run(
        artifact_run["params"],
        [first_acquisition, second_acquisition],
    )
    acquisition_blocker = control_imports._provider_directory_blocking_run(
        second_acquisition["params"],
        [first_acquisition, artifact_run],
    )

    assert artifact_blocker is None
    assert acquisition_blocker is None


def test_fhir_artifact_conflicts():
    acquisition_run = _provider_directory_active_run(
        "run_acquisition",
        "pdfhir_shared",
        "https://shared.example.org/fhir",
    )
    artifact_run = _provider_directory_artifact_run("run_artifact", "pdfhir_artifact")
    overlapping_artifact = _provider_directory_artifact_params("pdfhir_shared")
    second_artifact = _provider_directory_artifact_params("pdfhir_other")
    overlapping_acquisition = _provider_directory_acquisition_params(
        "pdfhir_artifact",
        "https://other.example.org/fhir",
    )

    assert control_imports._provider_directory_blocking_run(overlapping_artifact, [acquisition_run]) == acquisition_run
    assert control_imports._provider_directory_blocking_run(second_artifact, [artifact_run]) == artifact_run
    assert control_imports._provider_directory_blocking_run(overlapping_acquisition, [artifact_run]) == artifact_run


@pytest.mark.parametrize("source_id,blocked", [("pdfhir_shared", True), ("pdfhir_other", False)])
def test_fhir_recovery_classification_preserves_source_admission_scope(source_id, blocked):
    params_by_name = _provider_directory_recovery_params(source_id)
    acquisition = _provider_directory_active_run("run_acquisition", "pdfhir_shared", "https://shared.example.org/fhir")
    recovery_run_by_field = {"run_id": "run_recovery", "params": params_by_name}

    assert control_imports._provider_directory_operation(params_by_name) == (
        control_imports._PROVIDER_DIRECTORY_SCOPED_ARTIFACT,
        frozenset({source_id}),
        None,
    )
    assert control_imports._provider_directory_blocking_run(params_by_name, [acquisition]) == (
        acquisition if blocked else None
    )
    assert control_imports._provider_directory_blocking_run(acquisition["params"], [recovery_run_by_field]) == (
        recovery_run_by_field if blocked else None
    )


def test_fhir_source_local_relation_artifacts_allow_only_disjoint_parallel_work():
    relation_targets = "dataset_network_plan,dataset_affiliation_organization"
    first_params = _provider_directory_artifact_params(
        "pdfhir_first",
        publish_artifacts_targets=relation_targets,
    )
    first_run = _provider_directory_artifact_run(
        "run_first_summary",
        "pdfhir_first",
    )
    first_run["params"] = first_params
    disjoint_params = _provider_directory_artifact_params(
        "pdfhir_second",
        publish_artifacts_targets=relation_targets,
    )
    overlapping_params_by_name = {
        **disjoint_params,
        "source_ids": ["pdfhir_first"],
    }
    general_artifact_params = _provider_directory_artifact_params(
        "pdfhir_third",
        publish_artifacts_targets="address_archive,entity_address",
    )
    general_artifact_run = _provider_directory_artifact_run(
        "run_general",
        "pdfhir_general",
    )

    assert (
        control_imports._provider_directory_blocking_run(
            disjoint_params,
            [first_run],
        )
        is None
    )
    assert (
        control_imports._provider_directory_blocking_run(
            overlapping_params_by_name,
            [first_run],
        )
        == first_run
    )
    assert (
        control_imports._provider_directory_blocking_run(
            general_artifact_params,
            [first_run],
        )
        == first_run
    )
    assert (
        control_imports._provider_directory_blocking_run(
            disjoint_params,
            [general_artifact_run],
        )
        == general_artifact_run
    )


def test_fhir_relation_artifacts_share_source_overlap_rules_with_other_work():
    relation_params = _provider_directory_artifact_params(
        "pdfhir_relation",
        publish_artifacts_targets="dataset_network_plan",
    )
    relation_run = _provider_directory_artifact_run(
        "run_relation",
        "pdfhir_relation",
    )
    relation_run["params"] = relation_params
    disjoint_acquisition = _provider_directory_acquisition_params(
        "pdfhir_other",
        "https://other.example.org/fhir",
    )
    overlapping_acquisition = _provider_directory_acquisition_params(
        "pdfhir_relation",
        "https://relation.example.org/fhir",
    )

    assert (
        control_imports._provider_directory_blocking_run(
            disjoint_acquisition,
            [relation_run],
        )
        is None
    )
    assert (
        control_imports._provider_directory_blocking_run(
            overlapping_acquisition,
            [relation_run],
        )
        == relation_run
    )
    assert (
        control_imports._provider_directory_blocking_run(
            relation_params,
            [
                _provider_directory_active_run(
                    "run_other",
                    "pdfhir_other",
                    "https://other.example.org/fhir",
                )
            ],
        )
        is None
    )


def test_provider_directory_legacy_active_group_scope_controls_parallel_admission(monkeypatch):
    monkeypatch.setenv("HLTHPRT_PROVIDER_DIRECTORY_MAX_ACTIVE", "6")
    active = _legacy_provider_directory_active_run(
        "run_cigna",
        "pdfhir_cigna",
        "https://fhir.cigna.com/ProviderDirectory/v1",
    )
    idaho_params = _provider_directory_acquisition_params(
        "pdfhir_idaho",
        "https://api-idmedicaid.safhir.io/v1/api/provider-directory",
    )
    same_base_params = _provider_directory_acquisition_params(
        "pdfhir_other",
        "https://fhir.cigna.com/ProviderDirectory/v1",
    )

    assert control_imports._provider_directory_blocking_run(idaho_params, [active]) is None
    assert control_imports._provider_directory_blocking_run(same_base_params, [active]) == active


@pytest.mark.asyncio
async def test_create_import_run_replays_provider_directory_idempotency_key(monkeypatch):
    active = _provider_directory_active_run(
        "run_idaho",
        "pdfhir_idaho",
        "https://idaho.example.org/fhir",
    )

    database = _install_provider_admission_stubs(monkeypatch, [], idempotency_run=active)

    replayed_run, created = await create_import_run(
        {"importer": "provider-directory-fhir", "idempotency_key": "idaho-acquisition"}
    )

    assert created is False
    assert replayed_run == active
    assert [event[0] for event in database.events] == ["acquire", "scalar", "commit"]


@pytest.mark.asyncio
@pytest.mark.parametrize("lineage", ["outer", "nested", "both"])
async def test_create_import_run_replays_terminal_provider_directory_retry_child(monkeypatch, lineage):
    terminal_child_map = {
        "run_id": "run_child",
        "status": "failed",
        "importer": "provider-directory-fhir",
        "retry_of_run_id": "run_parent",
    }
    database = _ProviderAdmissionDb([terminal_child_map])

    async def fail_active_lookup(*_args):
        raise AssertionError("retry-child replay must precede active-run admission checks")

    async def fail_enqueue(_row):
        raise AssertionError("an existing terminal retry child must not enqueue again")

    monkeypatch.setattr(control_imports, "db", database)
    monkeypatch.setattr(control_imports, "_active_idempotency_run", fail_active_lookup)
    monkeypatch.setattr(control_imports, "_active_importer_runs", fail_active_lookup)
    monkeypatch.setattr(control_imports, "_enqueue_import_start", fail_enqueue)

    request_payload_map = _provider_retry_request("run_second_child", lineage)
    request_payload_map["idempotency_key"] = "new-idempotency-key"
    replayed_run, created = await create_import_run(request_payload_map)

    assert created is False
    assert replayed_run == terminal_child_map
    assert [event[0] for event in database.events] == ["acquire", "scalar", "all", "commit"]
    retry_lookup = database.events[2][1].compile().params
    assert retry_lookup["importer_1"] == "provider-directory-fhir"
    assert retry_lookup["retry_of_run_id_1"] == "run_parent"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "first_lineage,second_lineage", [("outer", "outer"), ("nested", "nested"), ("nested", "outer"), ("outer", "nested")]
)
async def test_concurrent_provider_directory_retries_converge_on_one_child(monkeypatch, first_lineage, second_lineage):
    """Serialize concurrent admissions and return the first direct child."""
    database = _ConcurrentProviderAdmissionDb()
    enqueue = _BlockingProviderEnqueue()

    async def retry_child(connection, retry_of_run_id):
        assert connection is database
        return database.retry_child_by_parent.get(retry_of_run_id)

    async def no_idempotency_run(_connection, importer, _idempotency_key):
        assert importer == "provider-directory-fhir"
        return None

    async def no_active_runs(_connection, _importer):
        return []

    database.query_rows = [{"run_id": "run_parent", "importer": "provider-directory-fhir", "params": {}}]
    monkeypatch.setattr(control_imports, "db", database)
    monkeypatch.setattr(control_imports, "_provider_directory_retry_child", retry_child)
    monkeypatch.setattr(control_imports, "_active_idempotency_run", no_idempotency_run)
    monkeypatch.setattr(control_imports, "_active_importer_runs", no_active_runs)
    monkeypatch.setattr(control_imports, "_enqueue_import_start", enqueue)

    first_task = asyncio.create_task(create_import_run(_provider_retry_request("run_child_one", first_lineage)))
    await enqueue.started.wait()
    second_result = await create_import_run(_provider_retry_request("run_child_two", second_lineage))
    enqueue.finish.set()
    first_result = await first_task

    assert first_result[1] is True
    assert second_result[1] is False
    assert first_result[0]["run_id"] == second_result[0]["run_id"] == "run_child_one"
    assert enqueue.calls == ["run_child_one"]
    assert [event[0] for event in database.events].count("status") == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("lineage", ["nested", "both"])
async def test_provider_retry_normalizes_parent_without_changing_source_scope(monkeypatch, lineage):
    database = _install_provider_admission_stubs(monkeypatch, [])
    database.query_rows = [
        {"run_id": run_id, "importer": "provider-directory-fhir", "params": {"allow_retained_pagination_reset": False}}
        for run_id in ("run_parent", "run_root")
    ]
    retry_child = AsyncMock(return_value=None)
    enqueue = AsyncMock(return_value={})
    monkeypatch.setattr(control_imports, "_provider_directory_retry_child", retry_child)
    monkeypatch.setattr(control_imports, "_enqueue_import_start", enqueue)
    request_payload_map = _provider_retry_request("run_child", lineage)
    params_by_name = {
        "retry_of_run_id": " run_parent ",
        "provider_directory_pagination_root_run_id": "run_root",
        "allow_retained_pagination_reset": False,
        "source_ids": ["source_alias_a", "source_alias_b"],
        "provider_directory_endpoint_scope": "https://directory.example.test/fhir",
    }
    request_payload_map["params"] = params_by_name
    original_request = json.loads(json.dumps(request_payload_map))
    created_run, created = await create_import_run(request_payload_map)
    assert created is True
    assert request_payload_map == original_request
    assert created_run["retry_of_run_id"] == "run_parent"
    retry_child.assert_awaited_once_with(database, "run_parent")
    queued_run = enqueue.await_args.args[0]
    assert queued_run["retry_of_run_id"] == "run_parent"
    assert queued_run["params"] == params_by_name
    inserted = next(event[1].compile().params for event in database.events if event[0] == "status")
    assert inserted["retry_of_run_id"] == "run_parent"
    assert inserted["params"] == params_by_name
    adapter = control_imports._SINGLE_JOB_ADAPTERS["provider-directory-fhir"]
    assert control_imports._adapter_payload(adapter, queued_run, queued_run["params"])["task"] == {
        "test_mode": False,
        **params_by_name,
        "retry_of_run_id": "run_parent",
    }


@pytest.mark.asyncio
async def test_provider_retry_rejects_conflicting_parents_before_replay(monkeypatch):
    database = _install_provider_admission_stubs(monkeypatch, [])
    replayed_run_map = {
        "run_id": "run_existing",
        "importer": "provider-directory-fhir",
        "retry_of_run_id": "run_parent",
    }
    retry_child = AsyncMock(return_value=replayed_run_map)
    idempotency_run = AsyncMock(return_value=replayed_run_map)
    enqueue = AsyncMock()
    monkeypatch.setattr(control_imports, "_provider_directory_retry_child", retry_child)
    monkeypatch.setattr(control_imports, "_active_idempotency_run", idempotency_run)
    monkeypatch.setattr(control_imports, "_enqueue_import_start", enqueue)
    with pytest.raises(ValueError, match="retry_parent_changed"):
        await create_import_run(
            {
                "importer": "provider-directory-fhir",
                "retry_of_run_id": "run_parent",
                "params": {"retry_of_run_id": "run_other"},
                "idempotency_key": "existing-key",
            }
        )
    assert database.events == []
    retry_child.assert_not_awaited()
    idempotency_run.assert_not_awaited()
    enqueue.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("importer", ["openaddresses", "mrf-source-discovery"])
async def test_nested_retry_normalization_is_limited_to_provider_directory(monkeypatch, importer):
    monkeypatch.setattr(control_imports.mrf_acquisition, "require_acquisition", AsyncMock())
    _install_provider_admission_stubs(monkeypatch, [])
    monkeypatch.setattr(control_imports, "find_earliest_active_run_by_importer", AsyncMock(return_value=None))
    admission = AsyncMock(return_value=None)
    enqueue = AsyncMock(return_value={})
    monkeypatch.setattr(control_imports, "_admit_import_row", admission)
    monkeypatch.setattr(control_imports, "_enqueue_import_start", enqueue)
    run, created = await create_import_run({"importer": importer, "params": {"retry_of_run_id": "run_parent"}})
    assert created is True
    assert run["retry_of_run_id"] is None
    assert admission.await_args.args[1]["retry_of_run_id"] is None
    assert enqueue.await_args.args[0]["params"] == {"retry_of_run_id": "run_parent"}


@pytest.mark.asyncio
@pytest.mark.parametrize("child_policy", [None, True, False])
@pytest.mark.parametrize("lineage", ["outer", "nested", "root"])
async def test_direct_provider_retry_preserves_retained_reset_policy(monkeypatch, child_policy, lineage):
    """Reject widening before insert/enqueue; queue the explicit false policy unchanged."""
    database = _install_provider_admission_stubs(monkeypatch, [])
    database.query_rows = [
        {
            "run_id": "run_parent",
            "importer": "provider-directory-fhir",
            "params": {"allow_retained_pagination_reset": False},
        }
    ]
    monkeypatch.setattr(control_imports, "_provider_directory_retry_child", AsyncMock(return_value=None))
    enqueue = AsyncMock(return_value={})
    monkeypatch.setattr(control_imports, "_enqueue_import_start", enqueue)
    params_by_name = {} if child_policy is None else {"allow_retained_pagination_reset": child_policy}
    request_payload_map = {"importer": "provider-directory-fhir", "params": params_by_name}
    if lineage == "outer":
        request_payload_map["retry_of_run_id"] = "run_parent"
    else:
        params_by_name["retry_of_run_id" if lineage == "nested" else "provider_directory_pagination_root_run_id"] = (
            "run_parent"
        )
    if child_policy is not False:
        with pytest.raises(ValueError, match="retained_pagination_reset_cannot_be_enabled"):
            await create_import_run(request_payload_map)
        assert not any(event[0] in {"status", "execute"} for event in database.events)
        enqueue.assert_not_awaited()
        return
    created_run, created = await create_import_run(request_payload_map)
    assert created is True
    assert created_run["params"]["allow_retained_pagination_reset"] is False
    assert enqueue.await_args.args[0]["params"]["allow_retained_pagination_reset"] is False
    inserted = next(event[1].compile().params for event in database.events if event[0] == "status")
    assert inserted["params"]["allow_retained_pagination_reset"] is False
    lookup = next(event[1].compile().params for event in database.events if event[0] == "all")
    assert lookup["importer_1"] == "provider-directory-fhir"
    assert set(lookup["run_id_1"]) == {"run_parent"}


@pytest.mark.asyncio
@pytest.mark.parametrize("damage", ["missing", "wrong-importer", "conflicting-parent", "root-no-reset", "self-root"])
async def test_direct_provider_retry_rejects_unverified_or_restrictive_ancestors(monkeypatch, damage):
    database = _install_provider_admission_stubs(monkeypatch, [])
    parent_run_map = {"run_id": "run_parent", "importer": "provider-directory-fhir", "params": {}}
    root_run_map = {"run_id": "run_root", "importer": "provider-directory-fhir", "params": {}}
    params_by_name = {"retry_of_run_id": "run_parent", "provider_directory_pagination_root_run_id": "run_root"}
    database.query_rows = [parent_run_map, root_run_map]
    expected = "retry_ancestor_unavailable"
    if damage == "missing":
        database.query_rows = [parent_run_map]
    elif damage == "wrong-importer":
        root_run_map["importer"] = "npi"
        database.query_rows = [parent_run_map]
    elif damage == "conflicting-parent":
        params_by_name["retry_of_run_id"] = "run_other"
        expected = "retry_parent_changed"
    elif damage == "self-root":
        params_by_name["provider_directory_pagination_root_run_id"] = "run_child"
        database.query_rows = [parent_run_map]
    else:
        root_run_map["params"]["allow_retained_pagination_reset"] = False
        expected = "retained_pagination_reset_cannot_be_enabled"
    monkeypatch.setattr(control_imports, "_provider_directory_retry_child", AsyncMock(return_value=None))
    enqueue = AsyncMock()
    monkeypatch.setattr(control_imports, "_enqueue_import_start", enqueue)
    with pytest.raises(ValueError, match=expected):
        await create_import_run(
            {
                "run_id": "run_child",
                "importer": "provider-directory-fhir",
                "retry_of_run_id": "run_parent",
                "params": params_by_name,
            }
        )
    assert not any(event[0] in {"status", "execute"} for event in database.events)
    enqueue.assert_not_awaited()


@pytest.mark.asyncio
async def test_direct_provider_retry_keeps_legacy_permissive_policy(monkeypatch):
    database = _install_provider_admission_stubs(monkeypatch, [])
    database.query_rows = [{"run_id": "run_parent", "importer": "provider-directory-fhir", "params": {}}]
    monkeypatch.setattr(control_imports, "_provider_directory_retry_child", AsyncMock(return_value=None))
    enqueue = AsyncMock(return_value={})
    monkeypatch.setattr(control_imports, "_enqueue_import_start", enqueue)
    run, created = await create_import_run({"importer": "provider-directory-fhir", "retry_of_run_id": "run_parent"})
    assert created is True
    assert "allow_retained_pagination_reset" not in run["params"]
    assert "allow_retained_pagination_reset" not in enqueue.await_args.args[0]["params"]


@pytest.mark.asyncio
async def test_fresh_provider_run_accepts_its_explicit_pagination_root(monkeypatch):
    database = _install_provider_admission_stubs(monkeypatch, [])
    enqueue = AsyncMock(return_value={})
    monkeypatch.setattr(control_imports, "_enqueue_import_start", enqueue)
    run, created = await create_import_run(
        {
            "run_id": "run_fresh",
            "importer": "provider-directory-fhir",
            "params": {"provider_directory_pagination_root_run_id": "run_fresh"},
        }
    )
    assert created is True
    assert run["params"]["provider_directory_pagination_root_run_id"] == "run_fresh"
    assert not any(event[0] == "all" for event in database.events)
    enqueue.assert_awaited_once()


@pytest.mark.asyncio
async def test_create_import_run_allows_disjoint_provider_directory_acquisition(monkeypatch):
    active = _legacy_provider_directory_active_run(
        "run_cigna",
        "pdfhir_cigna",
        "https://fhir.cigna.com/ProviderDirectory/v1",
    )

    async def fake_enqueue(row):
        assert database.committed is True
        database.events.append(("enqueue", row["run_id"]))
        return {
            "status": "queued",
            "phase_detail": "enqueued",
            "heartbeat_at": row["heartbeat_at"],
            "progress": {"message": "queued"},
            "metrics": {"queue": "arq:ProviderDirectoryFHIR"},
            "error": None,
        }

    database = _install_provider_admission_stubs(monkeypatch, [active])
    monkeypatch.setattr(control_imports, "_enqueue_import_start", fake_enqueue)

    created_run, created = await create_import_run(
        {
            "run_id": "run_idaho",
            "importer": "provider-directory-fhir",
            "idempotency_key": "idaho-acquisition",
            "params": _provider_directory_acquisition_params(
                "pdfhir_idaho",
                "https://api-idmedicaid.safhir.io/v1/api/provider-directory",
            ),
        }
    )

    assert created is True
    assert created_run["run_id"] == "run_idaho"
    assert [event[0] for event in database.events] == [
        "acquire",
        "scalar",
        "status",
        "commit",
        "enqueue",
        "execute",
    ]
    lock_event = database.events[1]
    assert "pg_advisory_xact_lock" in str(lock_event[1])
    assert lock_event[2] == {"lock_key": control_imports._PROVIDER_DIRECTORY_ADMISSION_LOCK_KEY}
    assert control_imports._PROVIDER_DIRECTORY_ADMISSION_LOCK_KEY != control_imports._IMPORT_RUN_ADVISORY_LOCK_KEY


@pytest.mark.asyncio
async def test_create_import_run_allows_disjoint_provider_directory_seed(monkeypatch):
    active = _provider_directory_active_run(
        "run_aetna",
        "pdfhir_aetna",
        "https://v2-api.aetna.com/fhir/providerdirectory",
    )

    async def fake_enqueue(row):
        assert database.committed is True
        database.events.append(("enqueue", row["run_id"]))
        return {
            "status": "queued",
            "phase_detail": "enqueued",
            "heartbeat_at": row["heartbeat_at"],
            "progress": {"message": "queued"},
            "metrics": {"queue": "arq:ProviderDirectoryFHIR"},
            "error": None,
        }

    database = _install_provider_admission_stubs(monkeypatch, [active])
    monkeypatch.setattr(control_imports, "_enqueue_import_start", fake_enqueue)

    created_run, created = await create_import_run(
        {
            "run_id": "run_verified_seed",
            "importer": "provider-directory-fhir",
            "idempotency_key": "verified-provider-seed",
            "params": _provider_directory_seed_params(
                "pdfhir_devoted",
                "pdfhir_simpra",
                "pdfhir_san_bernardino",
                "pdfhir_san_mateo",
            ),
        }
    )

    assert created is True
    assert created_run["run_id"] == "run_verified_seed"
    assert [event[0] for event in database.events] == [
        "acquire",
        "scalar",
        "status",
        "commit",
        "enqueue",
        "execute",
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("source_id", "endpoint_scope"),
    [
        ("pdfhir_cigna", "https://idaho.example.org/fhir"),
        ("pdfhir_idaho", "https://fhir.cigna.com/ProviderDirectory/v1"),
    ],
)
async def test_create_import_run_blocks_overlapping_provider_directory_scope(
    monkeypatch,
    source_id,
    endpoint_scope,
):
    active = _legacy_provider_directory_active_run(
        "run_cigna",
        "pdfhir_cigna",
        "https://fhir.cigna.com/ProviderDirectory/v1",
    )

    async def fail_enqueue(_row):
        raise AssertionError("overlapping provider-directory acquisition must not enqueue")

    _install_provider_admission_stubs(monkeypatch, [active])
    monkeypatch.setattr(control_imports, "_enqueue_import_start", fail_enqueue)

    row, created = await create_import_run(
        {
            "importer": "provider-directory-fhir",
            "params": _provider_directory_acquisition_params(source_id, endpoint_scope),
        }
    )

    assert created is False
    assert row == active


@pytest.mark.asyncio
async def test_create_import_run_blocks_recovery_during_same_source_acquisition(monkeypatch):
    active = _provider_directory_active_run("run_acquisition", "pdfhir_shared", "https://shared.example.org/fhir")
    database = _install_provider_admission_stubs(monkeypatch, [active])
    enqueue = AsyncMock()
    monkeypatch.setattr(control_imports, "_enqueue_import_start", enqueue)

    row, created = await create_import_run(
        {"importer": "provider-directory-fhir", "params": _provider_directory_recovery_params("pdfhir_shared")}
    )

    assert created is False
    assert row == active
    assert [event[0] for event in database.events] == ["acquire", "scalar", "commit"]
    enqueue.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "overrides,error",
    [
        ({"provider_directory_serving_generation": "invalid"}, "generation_invalid"),
        ({"provider_directory_serving_operation": "rollback"}, "request_invalid"),
        ({"import_resources": True}, "request_invalid"),
    ],
)
async def test_create_import_run_rejects_malformed_recovery_before_admission(monkeypatch, overrides, error):
    database = _ProviderAdmissionDb()
    admit, enqueue = AsyncMock(), AsyncMock()
    monkeypatch.setattr(control_imports, "db", database)
    monkeypatch.setattr(control_imports, "_admit_import_row", admit)
    monkeypatch.setattr(control_imports, "_enqueue_import_start", enqueue)

    with pytest.raises(ValueError, match=error):
        await create_import_run(
            {
                "importer": "provider-directory-fhir",
                "params": _provider_directory_recovery_params("pdfhir_shared", **overrides),
            }
        )

    assert database.events == []
    admit.assert_not_awaited()
    enqueue.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "unsafe_override",
    [
        {"stale_cleanup": True},
        {"publish_artifacts": True},
        {"publish_after_acquisition": True},
        {"publish_corroboration": True},
        {"source_concurrency": 2},
        {"canonical_backfill_only": True},
        {"contact_backfill_only": True},
        {"publish_artifacts_only": True},
        {"seed_only": True},
        {"provider_directory_endpoint_scope": "https://user:secret@example.org/fhir"},
    ],
)
async def test_create_import_run_blocks_unsafe_provider_directory_parallel_flags(
    monkeypatch,
    unsafe_override,
):
    active = _provider_directory_active_run(
        "run_cigna",
        "pdfhir_cigna",
        "https://fhir.cigna.com/ProviderDirectory/v1",
    )

    async def fail_enqueue(_row):
        raise AssertionError("unsafe provider-directory acquisition must not enqueue")

    _install_provider_admission_stubs(monkeypatch, [active])
    monkeypatch.setattr(control_imports, "_enqueue_import_start", fail_enqueue)
    params_by_name = _provider_directory_acquisition_params(
        "pdfhir_idaho",
        "https://idaho.example.org/fhir",
    )
    params_by_name.update(unsafe_override)

    blocked_run, created = await create_import_run({"importer": "provider-directory-fhir", "params": params_by_name})

    assert created is False
    assert blocked_run == active


@pytest.mark.asyncio
async def test_create_import_run_blocks_third_provider_directory_acquisition(monkeypatch):
    active_runs = [
        _provider_directory_active_run("run_one", "pdfhir_one", "https://one.example.org/fhir"),
        _provider_directory_active_run("run_two", "pdfhir_two", "https://two.example.org/fhir"),
    ]

    async def fail_enqueue(_row):
        raise AssertionError("third provider-directory acquisition must not enqueue")

    _install_provider_admission_stubs(monkeypatch, active_runs)
    monkeypatch.setattr(control_imports, "_enqueue_import_start", fail_enqueue)

    row, created = await create_import_run(
        {
            "importer": "provider-directory-fhir",
            "params": _provider_directory_acquisition_params(
                "pdfhir_three",
                "https://three.example.org/fhir",
            ),
        }
    )

    assert created is False
    assert row == active_runs[0]


def _address_build_run(heartbeat_age=dt.timedelta(0)):
    heartbeat_at = dt.datetime.now(dt.timezone.utc) - heartbeat_age
    return {
        "run_id": "run_address_build",
        "status": "running",
        "importer": "entity-address-unified",
        "heartbeat_at": heartbeat_at.isoformat().replace("+00:00", "Z"),
        "params": {},
    }


async def _submit_import(monkeypatch, importer, params_by_name):
    """Submit one import and return the replied run id plus whether it reached the queue."""
    enqueue = AsyncMock(return_value={"status": "queued"})
    monkeypatch.setattr(control_imports, "_enqueue_import_start", enqueue)
    monkeypatch.setattr(control_imports, "find_earliest_active_run_by_importer", AsyncMock(return_value=None))
    run, created = await create_import_run({"importer": importer, "params": params_by_name})
    assert enqueue.await_count == int(created)
    return run["run_id"], created


_ACQUISITION_PARAMS = _provider_directory_acquisition_params("pdfhir_one", "https://one.example.org/fhir")
_OVERLAY_WRITER_PARAMS = [
    pytest.param(_provider_directory_artifact_params("pdfhir_one"), id="publish"),
    pytest.param(_provider_directory_recovery_params("pdfhir_one"), id="recovery"),
    pytest.param({**_ACQUISITION_PARAMS, "publish_after_acquisition": True}, id="publish-after-acquisition"),
    pytest.param({}, id="defaults"),
]
_OVERLAY_NEUTRAL_PARAMS = [
    pytest.param(_ACQUISITION_PARAMS, id="acquisition"),
    pytest.param(_provider_directory_seed_params("pdfhir_one"), id="seed"),
]


@pytest.mark.asyncio
@pytest.mark.parametrize("directory_params", _OVERLAY_WRITER_PARAMS)
async def test_overlay_writer_and_address_build_exclude_each_other(monkeypatch, directory_params):
    database = _install_provider_admission_stubs(monkeypatch, [], active_address_runs=[_address_build_run()])
    assert await _submit_import(monkeypatch, "provider-directory-fhir", directory_params) == (
        "run_address_build",
        False,
    )
    directory_lock = database.events[1][2]

    directory_run_map = {**_provider_directory_artifact_run("run_publish", "pdfhir_one"), "params": directory_params}
    database = _install_provider_admission_stubs(monkeypatch, [directory_run_map])
    assert await _submit_import(monkeypatch, "entity-address-unified", {}) == ("run_publish", False)
    assert [event[0] for event in database.events] == ["acquire", "scalar", "commit"]
    assert database.events[1][2] == directory_lock


@pytest.mark.asyncio
@pytest.mark.parametrize("directory_params", _OVERLAY_NEUTRAL_PARAMS)
async def test_overlay_neutral_directory_run_and_address_build_may_overlap(monkeypatch, directory_params):
    _install_provider_admission_stubs(monkeypatch, [], active_address_runs=[_address_build_run()])
    assert (await _submit_import(monkeypatch, "provider-directory-fhir", directory_params))[1] is True

    directory_run_map = {**_provider_directory_artifact_run("run_directory", "pdfhir_one"), "params": directory_params}
    _install_provider_admission_stubs(monkeypatch, [directory_run_map])
    assert (await _submit_import(monkeypatch, "entity-address-unified", {}))[1] is True


@pytest.mark.asyncio
async def test_overlay_exclusion_ignores_runs_without_a_recent_heartbeat(monkeypatch):
    stale_address_run_map = _address_build_run(heartbeat_age=dt.timedelta(minutes=16))
    _install_provider_admission_stubs(monkeypatch, [], active_address_runs=[stale_address_run_map])
    publish_params = _provider_directory_artifact_params("pdfhir_one")
    assert (await _submit_import(monkeypatch, "provider-directory-fhir", publish_params))[1] is True

    stale_publish_run_map = {
        **_provider_directory_artifact_run("run_publish", "pdfhir_one"),
        "heartbeat_at": stale_address_run_map["heartbeat_at"],
    }
    _install_provider_admission_stubs(monkeypatch, [stale_publish_run_map])
    assert (await _submit_import(monkeypatch, "entity-address-unified", {}))[1] is True


def test_provider_directory_capacity_override_allows_third_disjoint_acquisition(monkeypatch):
    monkeypatch.setenv("HLTHPRT_PROVIDER_DIRECTORY_MAX_ACTIVE", "6")
    active_runs = [
        _provider_directory_active_run("run_one", "pdfhir_one", "https://one.example.org/fhir"),
        _provider_directory_active_run("run_two", "pdfhir_two", "https://two.example.org/fhir"),
    ]
    requested_params = _provider_directory_acquisition_params(
        "pdfhir_three",
        "https://three.example.org/fhir",
    )

    assert control_imports._provider_directory_blocking_run(requested_params, active_runs) is None


class _CancelUpdateResult:
    """Minimal SQLAlchemy result stub for cancel update tests."""

    rowcount = 1

    def scalar_one_or_none(self):
        return None


class _CancelDbUpdateRecorder:
    """Capture update parameters written by request_cancel."""

    def __init__(self):
        self.update_parameters: list[dict[str, object]] = []
        self.lookup_attempts = 0

    async def execute(self, statement):
        parameters = statement.compile().params
        if "metrics" not in parameters:
            metrics_expression = statement._values[ImportRun.__table__.c.metrics]
            assert isinstance(metrics_expression, sa.sql.elements.Case)
            parameters["metrics"] = metrics_expression.else_.clause.value
        self.update_parameters.append(parameters)
        return _CancelUpdateResult()

    async def scalar(self, *_args, **_kwargs):
        # This recorder models a schema from before exact-wave ownership.
        return None

    def merged_run(self, source_run: dict[str, object]) -> dict[str, object]:
        # These fixtures exercise the non-pricing CASE branch; pricing has native coverage.
        assert source_run.get("importer") not in control_imports.PRICING_IMPORTERS
        latest_update = self.update_parameters[-1]
        return {
            **source_run,
            "status": latest_update["status"],
            "phase_detail": latest_update["phase_detail"],
            "finished_at": latest_update["finished_at"],
            "progress": latest_update["progress"],
            "metrics": latest_update["metrics"],
        }


def _running_ptg_cancel_run(
    run_id: str,
    *,
    pct: int,
    queue: str,
    worker_class: str,
    resource_class: str,
) -> dict[str, object]:
    """Build a running PTG run fixture for active-cancel tests."""
    return {
        "run_id": run_id,
        "importer": "ptg",
        "status": "running",
        "progress": {"pct": pct},
        "metrics": {"queue": queue, "worker_class": worker_class},
        "params": {"resource_class": resource_class},
        "finished_at": None,
    }


def _install_running_cancel_stubs(monkeypatch, source_run: dict[str, object], delete_worker_jobs):
    """Patch request_cancel dependencies for running-worker cancel tests."""
    database_recorder = _CancelDbUpdateRecorder()

    async def fake_get_import_run(_run_id):
        database_recorder.lookup_attempts += 1
        if database_recorder.lookup_attempts == 1:
            return source_run
        return database_recorder.merged_run(source_run)

    async def fake_set_cancel_flag(run_id):
        return {"redis": True, "key": f"cancel:{run_id}", "ttl_seconds": 10}

    monkeypatch.setattr(control_imports, "db", database_recorder)
    monkeypatch.setattr(control_imports, "get_import_run", fake_get_import_run)
    monkeypatch.setattr(control_imports, "_set_cancel_flag", fake_set_cancel_flag)
    monkeypatch.setattr(
        control_imports,
        "_remove_queued_job",
        AsyncMock(
            return_value={
                "redis": True,
                "removed": False,
                "reason": "job already claimed",
            }
        ),
    )
    monkeypatch.setattr(control_imports, "_delete_active_worker_jobs", delete_worker_jobs)
    return database_recorder


def _install_queued_cancel_stubs(
    monkeypatch,
    source_run_map: dict[str, object],
    queued_signal_by_name: dict[str, object],
    kubernetes_signal_by_name: dict[str, object],
):
    """Install deterministic queue, cancel-flag, and worker cleanup responses."""
    database_recorder = _CancelDbUpdateRecorder()

    async def fake_get_import_run(_run_id):
        database_recorder.lookup_attempts += 1
        if database_recorder.lookup_attempts == 1:
            return source_run_map
        return database_recorder.merged_run(source_run_map)

    remove_queued_job = AsyncMock(return_value=queued_signal_by_name)
    set_cancel_flag = AsyncMock(
        return_value={
            "redis": True,
            "key": f"cancel:{source_run_map['run_id']}",
            "ttl_seconds": 10,
        }
    )
    delete_active_worker_jobs = AsyncMock(return_value=kubernetes_signal_by_name)
    monkeypatch.setattr(control_imports, "db", database_recorder)
    monkeypatch.setattr(control_imports, "get_import_run", fake_get_import_run)
    monkeypatch.setattr(control_imports, "_remove_queued_job", remove_queued_job)
    monkeypatch.setattr(control_imports, "_set_cancel_flag", set_cancel_flag)
    monkeypatch.setattr(
        control_imports,
        "_delete_active_worker_jobs",
        delete_active_worker_jobs,
    )
    return remove_queued_job, set_cancel_flag, delete_active_worker_jobs


@pytest.mark.asyncio
async def test_sync_terminal_worker_failure_reads_back_a_lost_race(monkeypatch):
    run_by_field = {"run_id": "run_npi_race", "importer": "npi", "status": "running", "progress": {}, "metrics": {}}
    latest_by_field = {**run_by_field, "status": "finalizing"}
    database = types.SimpleNamespace(
        execute=AsyncMock(
            side_effect=[
                types.SimpleNamespace(rowcount=0),
                types.SimpleNamespace(scalar_one_or_none=lambda: latest_by_field),
            ]
        )
    )
    monkeypatch.setattr(control_imports, "db", database)
    failed_state_by_field = {
        "status": "failed",
        "items": [{"job_status": "failed", "terminal_failed": True, "failure": {"reason": "Error", "exitCode": 1}}],
    }
    monkeypatch.setattr(control_imports, "_active_worker_state", AsyncMock(return_value=failed_state_by_field))

    result = await control_imports._sync_terminal_worker_failure(run_by_field)

    assert result["status"] == "finalizing"
    assert database.execute.await_count == 2


@pytest.mark.asyncio
async def test_sync_terminal_worker_failure_persists_oom_evidence(monkeypatch):
    """Persist OOMKilled evidence and invoke post-commit ARQ cleanup once."""
    source_run = _running_ptg_cancel_run(
        "run_ptg_oom",
        pct=80,
        queue="arq:PTGNormal",
        worker_class="process.PTGNormal",
        resource_class="normal",
    )
    terminal_state_map = {
        "status": "failed",
        "items": [
            {
                "queue": "arq:PTGNormal",
                "worker_class": "process.PTGNormal",
                "job_name": "hpw-mrf-process-ptgnormal-start-9d32f9a072",
                "job_status": "failed",
                "terminal_failed": True,
                "failure": {
                    "pod_name": "hpw-mrf-process-ptgnormal-start-9d32f9a072-72nnt",
                    "container": "worker",
                    "reason": "OOMKilled",
                    "exitCode": 137,
                },
            }
        ],
    }

    async def fake_active_worker_state(run):
        assert run == source_run
        return terminal_state_map

    database_recorder = _CancelDbUpdateRecorder()
    monkeypatch.setattr(control_imports, "db", database_recorder)
    monkeypatch.setattr(control_imports, "_active_worker_state", fake_active_worker_state)
    monkeypatch.setattr(control_imports, "is_ptg_wave_owned_run", AsyncMock(return_value=False))
    cleanup_mock = AsyncMock(return_value={"redis": True, "removed": True, "deleted_keys": 3})
    monkeypatch.setattr(control_imports, "_cleanup_failed_worker_arq_state", cleanup_mock)

    synced_run = await control_imports._sync_terminal_worker_failure(source_run)

    assert synced_run["status"] == "failed"
    assert synced_run["phase_detail"] == "worker job failed"
    assert synced_run["metrics"]["terminal_worker_state"] == terminal_state_map
    assert synced_run["error"]["code"] == "worker_job_failed"
    assert synced_run["error"]["reason"] == "OOMKilled"
    assert synced_run["error"]["exitCode"] == 137
    assert database_recorder.update_parameters[-1]["status"] == "failed"
    cleanup_mock.assert_awaited_once_with(
        synced_run, worker_status=terminal_state_map, failed_item=terminal_state_map["items"][0], has_cms_attempt=False
    )


@pytest.mark.asyncio
async def test_request_cancel_returns_missing_and_terminal_runs(monkeypatch):
    """Leave missing and already terminal runs unchanged."""
    terminal_run_map = {"run_id": "run_done", "status": "succeeded"}
    get_import_run = AsyncMock(side_effect=[None, terminal_run_map])
    monkeypatch.setattr(control_imports, "get_import_run", get_import_run)

    assert await control_imports.request_cancel("run_missing") is None
    assert await control_imports.request_cancel("run_done") == terminal_run_map


def test_invalid_worker_delete_count_is_not_terminalized():
    """Treat an invalid Kubernetes deletion count as no deletion proof."""
    cancel_signal_map = {
        "kubernetes": {
            "enabled": True,
            "deleted": object(),
            "items": [],
        }
    }

    assert not control_imports._has_terminalized_active_worker_cancel_signal(cancel_signal_map)


@pytest.mark.asyncio
async def test_request_cancel_finishes_pending_adapter_run(monkeypatch):
    request_count_by_kind = {"get": 0}
    current_run_map = {
        "run_id": "run_pending",
        "status": "queued",
        "progress": {"pct": 0},
        "metrics": {"enqueue_adapter": "pending"},
        "finished_at": None,
    }

    class FakeResult:
        def scalar_one_or_none(self):
            return None

    class FakeDb:
        async def execute(self, _statement):
            return FakeResult()

    async def fake_get(_run_id):
        request_count_by_kind["get"] += 1
        if request_count_by_kind["get"] == 1:
            return current_run_map
        return {
            **current_run_map,
            "status": "canceled",
            "metrics": {
                "enqueue_adapter": "pending",
                "cancel_signal": {"redis": False, "pending_adapter": True},
            },
        }

    monkeypatch.setattr(control_imports, "db", FakeDb())
    monkeypatch.setattr(control_imports, "get_import_run", fake_get)

    cancel_result_map = await control_imports.request_cancel("run_pending")

    assert cancel_result_map["status"] == "canceled"
    assert cancel_result_map["metrics"]["cancel_signal"] == {
        "redis": False,
        "pending_adapter": True,
    }


@pytest.mark.asyncio
async def test_request_cancel_finishes_queued_arq_run(monkeypatch):
    """Cancel queued ARQ work after fencing both queue and worker launch paths."""
    current_run_map = {
        "run_id": "run_queued",
        "status": "queued",
        "progress": {"pct": 0},
        "metrics": {"enqueue_adapter": "arq_single_job", "queue": "arq:NPI", "job_id": "job_1"},
        "finished_at": None,
    }
    remove_queued_job, set_cancel_flag, delete_active_worker_jobs = _install_queued_cancel_stubs(
        monkeypatch,
        current_run_map,
        {
            "redis": True,
            "queue": "arq:NPI",
            "job_id": "job_1",
            "removed": True,
            "deleted_job_key": True,
        },
        {"enabled": True, "deleted": 0, "items": []},
    )

    cancel_result_map = await control_imports.request_cancel("run_queued")

    assert cancel_result_map["status"] == "canceled"
    assert cancel_result_map["metrics"]["cancel_signal"]["removed"] is True
    remove_queued_job.assert_awaited_once_with(current_run_map)
    set_cancel_flag.assert_awaited_once_with("run_queued")
    delete_active_worker_jobs.assert_awaited_once_with(current_run_map)


@pytest.mark.asyncio
async def test_request_cancel_deletes_launched_worker_for_queued_arq_run(
    monkeypatch,
):
    """Delete a launched worker even before its queued run marks itself running."""
    source_run_map = {
        "run_id": "run_queued_launched",
        "importer": "provider-directory-fhir",
        "status": "queued",
        "progress": {"pct": 0},
        "metrics": {
            "enqueue_adapter": "arq_single_job",
            "queue": "arq:ProviderDirectoryFHIR",
            "job_id": "job_launched",
        },
        "finished_at": None,
    }
    remove_queued_job, set_cancel_flag, delete_active_worker_jobs = _install_queued_cancel_stubs(
        monkeypatch,
        source_run_map,
        {
            "redis": True,
            "queue": "arq:ProviderDirectoryFHIR",
            "job_id": "job_launched",
            "removed": False,
            "deleted_job_key": True,
        },
        {
            "enabled": True,
            "namespace": "healthporta-dev",
            "deleted": 1,
            "items": [{"job_name": "worker-job", "deleted": True}],
        },
    )

    cancel_result_map = await control_imports.request_cancel("run_queued_launched")

    assert cancel_result_map["status"] == "canceled"
    assert cancel_result_map["phase_detail"] == "canceled active worker"
    cancel_signal_by_name = cancel_result_map["metrics"]["cancel_signal"]
    assert cancel_signal_by_name["removed"] is False
    assert cancel_signal_by_name["cancel_flag"]["redis"] is True
    assert cancel_signal_by_name["kubernetes"]["deleted"] == 1
    remove_queued_job.assert_awaited_once_with(source_run_map)
    set_cancel_flag.assert_awaited_once_with("run_queued_launched")
    delete_active_worker_jobs.assert_awaited_once_with(source_run_map)


@pytest.mark.asyncio
async def test_request_cancel_keeps_uncertain_queued_worker_canceling(
    monkeypatch,
):
    """Keep canceling when neither queue removal nor worker cleanup is proven."""
    source_run_map = {
        "run_id": "run_queued_uncertain",
        "importer": "provider-directory-fhir",
        "status": "queued",
        "progress": {"pct": 0},
        "metrics": {
            "enqueue_adapter": "arq_single_job",
            "queue": "arq:ProviderDirectoryFHIR",
            "job_id": "job_uncertain",
        },
        "finished_at": None,
    }
    _install_queued_cancel_stubs(
        monkeypatch,
        source_run_map,
        {"redis": True, "removed": False, "deleted_job_key": True},
        {
            "enabled": True,
            "deleted": 0,
            "items": [],
            "errors": [{"status": 503, "error": "worker lookup failed"}],
        },
    )

    cancel_result_map = await control_imports.request_cancel("run_queued_uncertain")

    assert cancel_result_map["status"] == "canceling"
    assert cancel_result_map["phase_detail"] == "cancel requested"
    assert cancel_result_map["finished_at"] is None
    assert cancel_result_map["metrics"]["cancel_signal"]["kubernetes"]["errors"]


@pytest.mark.parametrize("cleanup_key", ["identity_mismatch", "identity_unavailable"])
@pytest.mark.asyncio
async def test_request_cancel_retries_unverified_queue_identity(
    monkeypatch,
    cleanup_key,
):
    source_run_map = {
        "run_id": "run_queued_unverified",
        "importer": "facility-anchors",
        "status": "queued",
        "progress": {"pct": 0},
        "metrics": {"enqueue_adapter": "arq_single_job"},
        "finished_at": None,
    }
    remove_queued_job, _, delete_active_worker_jobs = _install_queued_cancel_stubs(
        monkeypatch,
        source_run_map,
        {"redis": False, "removed": False},
        {"enabled": True, "deleted": 0, "items": []},
    )
    remove_queued_job.side_effect = [
        {"redis": False, "removed": False, cleanup_key: True},
        {"redis": True, "removed": True, "deleted_job_key": True},
    ]
    delete_active_worker_jobs.side_effect = [
        {"enabled": True, "deleted": 1, "items": [{"deleted": True}]},
        {"enabled": True, "deleted": 0, "items": []},
    ]

    first_cancel_result_map = await control_imports.request_cancel("run_queued_unverified")
    retried_cancel_result_map = await control_imports.request_cancel("run_queued_unverified")

    assert first_cancel_result_map["status"] == "canceling"
    assert first_cancel_result_map["phase_detail"] == "cancel requested"
    assert first_cancel_result_map["finished_at"] is None
    assert retried_cancel_result_map["status"] == "canceled"
    assert retried_cancel_result_map["metrics"]["cancel_signal"]["removed"] is True


def test_queued_arq_cancel_completion_requires_a_durable_fence():
    no_worker_after_cancel_flag_map = {
        "removed": False,
        "cancel_flag": {"redis": True},
        "kubernetes": {"enabled": True, "deleted": 0, "items": []},
    }

    assert control_imports._is_queued_arq_cancel_completed(no_worker_after_cancel_flag_map)
    assert not control_imports._is_queued_arq_cancel_completed(
        {
            **no_worker_after_cancel_flag_map,
            "cancel_flag": {"redis": False},
        }
    )
    assert not control_imports._is_queued_arq_cancel_completed(
        {
            **no_worker_after_cancel_flag_map,
            "kubernetes": {"enabled": False, "items": []},
        }
    )


@pytest.mark.asyncio
async def test_cancel_persistence_returns_terminal_row_when_cas_loses(
    monkeypatch,
):
    """Suppress synthetic cancel events after a concurrent terminal commit."""
    terminal_run_map = {
        "run_id": "run_terminal_won",
        "status": "succeeded",
        "progress": {"message": "succeeded"},
        "metrics": {"rows": 10},
    }
    update_result = types.SimpleNamespace(rowcount=0)
    execute_update = AsyncMock(return_value=update_result)
    get_import_run = AsyncMock(return_value=terminal_run_map)
    write_live_progress = Mock()
    publish_status_event = Mock()
    monkeypatch.setattr(
        control_imports,
        "db",
        types.SimpleNamespace(execute=execute_update),
    )
    monkeypatch.setattr(control_imports, "get_import_run", get_import_run)
    monkeypatch.setattr(
        control_imports,
        "_write_run_live_progress",
        write_live_progress,
    )
    monkeypatch.setattr(
        control_imports,
        "enqueue_status_event",
        publish_status_event,
    )

    result_map = await control_imports._persist_cancel_request(
        "run_terminal_won",
        current_run={"finished_at": None},
        requested_at=control_imports.utc_now(),
        cancel_state_by_name={
            "canceled_now": True,
            "status": "canceled",
            "phase_detail": "canceled active worker",
            "progress": {"message": "canceled"},
        },
        run_metrics_by_name={"cancel_signal": {"redis": True}},
    )

    assert result_map == terminal_run_map
    write_live_progress.assert_not_called()
    publish_status_event.assert_not_called()


@pytest.mark.asyncio
async def test_cancel_persistence_skips_events_when_updated_row_is_missing(
    monkeypatch,
):
    """Avoid publishing a synthetic event when the updated row disappears."""
    execute_update = AsyncMock(return_value=types.SimpleNamespace(rowcount=1))
    write_live_progress = Mock()
    publish_status_event = Mock()
    monkeypatch.setattr(
        control_imports,
        "db",
        types.SimpleNamespace(execute=execute_update),
    )
    monkeypatch.setattr(
        control_imports,
        "get_import_run",
        AsyncMock(return_value=None),
    )
    monkeypatch.setattr(
        control_imports,
        "_write_run_live_progress",
        write_live_progress,
    )
    monkeypatch.setattr(
        control_imports,
        "enqueue_status_event",
        publish_status_event,
    )

    result_map = await control_imports._persist_cancel_request(
        "run_removed_after_update",
        current_run={"finished_at": None},
        requested_at=control_imports.utc_now(),
        cancel_state_by_name={
            "canceled_now": False,
            "status": "canceling",
            "phase_detail": "cancel requested",
            "progress": {"message": "cancel requested"},
        },
        run_metrics_by_name={"cancel_signal": {"redis": True}},
    )

    assert result_map is None
    write_live_progress.assert_not_called()
    publish_status_event.assert_not_called()


@pytest.mark.parametrize("is_queued_arq", [False, True])
@pytest.mark.asyncio
async def test_arq_cancel_sets_fence_before_cleanup(monkeypatch, is_queued_arq):
    """Fence a popped worker before cleaning queued or active ARQ state."""
    call_order_list = []
    source_run_map = {"run_id": "run_ordered"}

    async def fake_set_cancel_flag(_run_id):
        call_order_list.append("cancel_flag")
        return {"redis": True}

    async def fake_remove_queued_job(_run):
        call_order_list.append("queue")
        return {"redis": True, "removed": False}

    async def fake_delete_active_worker_jobs(_run):
        call_order_list.append("kubernetes")
        return {"enabled": True, "deleted": 0, "items": []}

    monkeypatch.setattr(control_imports, "_set_cancel_flag", fake_set_cancel_flag)
    monkeypatch.setattr(control_imports, "_remove_queued_job", fake_remove_queued_job)
    monkeypatch.setattr(
        control_imports,
        "_delete_active_worker_jobs",
        fake_delete_active_worker_jobs,
    )

    signal_by_name = await control_imports._cancel_signal_for_run(
        source_run_map,
        run_id="run_ordered",
        is_pending_adapter=False,
        is_queued_arq=is_queued_arq,
    )

    assert call_order_list == ["cancel_flag", "queue", "kubernetes"]
    if is_queued_arq:
        assert signal_by_name["cancel_flag"] == {"redis": True}
    else:
        assert signal_by_name["redis"] is True
        assert signal_by_name["arq_cleanup"] == {
            "redis": True,
            "removed": False,
        }


@pytest.mark.asyncio
async def test_arq_cancel_retains_flag_and_refuses_mutation_on_identity_mismatch(
    monkeypatch,
):
    set_cancel_flag = AsyncMock(return_value={"redis": True})
    remove_queued_job = AsyncMock(return_value={"redis": True, "removed": False, "identity_mismatch": True})
    delete_active_worker_jobs = AsyncMock(return_value={"enabled": True, "deleted": 1})
    monkeypatch.setattr(control_imports, "_set_cancel_flag", set_cancel_flag)
    monkeypatch.setattr(control_imports, "_remove_queued_job", remove_queued_job)
    monkeypatch.setattr(
        control_imports,
        "_delete_active_worker_jobs",
        delete_active_worker_jobs,
    )

    signal_by_name = await control_imports._cancel_signal_for_run(
        {"run_id": "run_mismatch"},
        run_id="run_mismatch",
        is_pending_adapter=False,
        is_queued_arq=True,
    )

    assert signal_by_name["cancel_flag"] == {"redis": True}
    assert signal_by_name["identity_mismatch"] is True
    assert signal_by_name["kubernetes"] == {"enabled": True, "deleted": 1}
    set_cancel_flag.assert_awaited_once_with("run_mismatch")
    delete_active_worker_jobs.assert_awaited_once_with({"run_id": "run_mismatch"})


@pytest.mark.parametrize("cleanup_key", ["identity_mismatch", "identity_unavailable"])
def test_queued_arq_cancel_requires_exact_redis_cleanup_identity(cleanup_key):
    assert not control_imports._is_queued_arq_cancel_completed(
        {
            cleanup_key: True,
            "removed": False,
            "cancel_flag": {"redis": True},
            "kubernetes": {"enabled": True, "deleted": 0, "items": []},
        }
    )


def test_cancel_progress_preserves_exact_worker_attempt_ownership():
    progress_by_name = control_imports._cancel_progress_by_name(
        canceled_now=False,
        current_progress={
            "pct": 25,
            "attempt_id": "run_running:0123456789abcdef",
            "attempt_started_at": "2026-08-09T01:02:03.000000+00:00",
        },
    )

    assert progress_by_name["attempt_id"] == "run_running:0123456789abcdef"
    assert progress_by_name["attempt_started_at"] == ("2026-08-09T01:02:03.000000+00:00")


@pytest.mark.parametrize(
    "current_progress",
    [
        {"pct": 25, "attempt_id": "run_running:attempt"},
        {"pct": 25, "attempt_started_at": "2026-08-09T01:02:03+00:00"},
        {
            "pct": 25,
            "attempt_id": " run_running:attempt",
            "attempt_started_at": "2026-08-09T01:02:03+00:00",
        },
    ],
)
def test_cancel_progress_never_persists_partial_attempt_ownership(
    current_progress,
):
    progress_by_name = control_imports._cancel_progress_by_name(
        canceled_now=False,
        current_progress=current_progress,
    )

    assert "attempt_id" not in progress_by_name
    assert "attempt_started_at" not in progress_by_name


@pytest.mark.asyncio
async def test_request_cancel_marks_running_run_canceling(monkeypatch):
    request_count_by_kind = {"get": 0}
    current_run_map = {
        "run_id": "run_running",
        "importer": "npi",
        "status": "running",
        "progress": {"pct": 25},
        "metrics": {},
        "finished_at": None,
    }

    class FakeResult:
        def scalar_one_or_none(self):
            return None

    class FakeDb:
        async def execute(self, _statement):
            return FakeResult()

    async def fake_get(_run_id):
        request_count_by_kind["get"] += 1
        if request_count_by_kind["get"] == 1:
            return current_run_map
        return {
            **current_run_map,
            "status": "canceling",
            "metrics": {"cancel_signal": {"redis": True, "key": "cancel:run_running", "ttl_seconds": 10}},
        }

    async def fake_set_cancel_flag(run_id):
        return {"redis": True, "key": f"cancel:{run_id}", "ttl_seconds": 10}

    monkeypatch.setattr(control_imports, "db", FakeDb())
    monkeypatch.setattr(control_imports, "get_import_run", fake_get)
    monkeypatch.setattr(control_imports, "_set_cancel_flag", fake_set_cancel_flag)
    monkeypatch.setattr(
        control_imports,
        "_remove_queued_job",
        AsyncMock(return_value={"redis": True, "removed": False}),
    )

    cancel_result_map = await control_imports.request_cancel("run_running")

    assert cancel_result_map["status"] == "canceling"
    assert cancel_result_map["metrics"]["cancel_signal"]["redis"] is True


@pytest.mark.asyncio
async def test_request_cancel_records_kubernetes_worker_job_deletion(monkeypatch):
    source_run = _running_ptg_cancel_run(
        "run_ptg",
        pct=25,
        queue="arq:PTGLarge",
        worker_class="process.PTGLarge",
        resource_class="large",
    )

    async def fake_delete_active_worker_jobs(run):
        assert control_imports._active_worker_cancel_payload(run) == {
            "run_id": "run_ptg",
            "importer": "ptg",
            "status": "running",
            "queue": "arq:PTGLarge",
            "worker_class": "process.PTGLarge",
            "resource_class": "large",
        }
        return {"enabled": True, "namespace": "healthporta-dev", "deleted": 1}

    _install_running_cancel_stubs(monkeypatch, source_run, fake_delete_active_worker_jobs)

    cancel_response = await control_imports.request_cancel("run_ptg")

    assert cancel_response["status"] == "canceled"
    assert cancel_response["phase_detail"] == "canceled active worker"
    assert cancel_response["finished_at"] is not None
    assert cancel_response["progress"] == {"unit": "run", "total": 1, "done": 1, "pct": 100, "message": "canceled"}
    assert cancel_response["metrics"]["cancel_signal"]["redis"] is True
    assert cancel_response["metrics"]["cancel_signal"]["kubernetes"] == {
        "enabled": True,
        "namespace": "healthporta-dev",
        "deleted": 1,
    }


@pytest.mark.asyncio
async def test_request_cancel_finishes_when_kubernetes_worker_job_already_terminal(monkeypatch):
    source_run = _running_ptg_cancel_run(
        "run_ptg_terminal",
        pct=40,
        queue="arq:PTGNormal",
        worker_class="process.PTGNormal",
        resource_class="normal",
    )

    async def fake_delete_active_worker_jobs(_run):
        return {
            "enabled": True,
            "namespace": "healthporta-dev",
            "deleted": 0,
            "items": [
                {
                    "job_name": "hpw-mrf-process-ptgnormal-start-c5cded3c22",
                    "worker_class": "process.PTGNormal",
                    "deleted": False,
                    "reason": "terminal",
                }
            ],
        }

    _install_running_cancel_stubs(monkeypatch, source_run, fake_delete_active_worker_jobs)

    cancel_response = await control_imports.request_cancel("run_ptg_terminal")

    assert cancel_response["status"] == "canceled"
    assert cancel_response["phase_detail"] == "canceled active worker"
    assert cancel_response["finished_at"] is not None
    assert cancel_response["progress"] == {"unit": "run", "total": 1, "done": 1, "pct": 100, "message": "canceled"}
    assert cancel_response["metrics"]["cancel_signal"]["kubernetes"]["items"][0]["reason"] == "terminal"


@pytest.mark.asyncio
async def test_request_cancel_rejects_running_non_cancelable_importer(monkeypatch):
    async def fake_get(_run_id):
        return {
            "run_id": "run_claims",
            "importer": "claims-pricing",
            "status": "running",
            "progress": {"pct": 25},
            "metrics": {},
        }

    monkeypatch.setattr(control_imports, "get_import_run", fake_get)

    with pytest.raises(ValueError, match="does not support canceling active runs"):
        await control_imports.request_cancel("run_claims")


@pytest.mark.asyncio
async def test_finalize_import_run_enqueues_finish_and_marks_finalizing(monkeypatch):
    current_run_map = {
        "run_id": "run_claims",
        "importer": "claims-pricing",
        "status": "running",
        "params": {"test": True, "import_id": "20260603"},
        "metrics": {"total_chunks": 1},
        "import_id": None,
    }
    executed_statements = []

    class FakeResult:
        def scalar_one_or_none(self):
            return current_run_map

    class FakeDb:
        async def execute(self, statement):
            executed_statements.append(statement)
            return FakeResult()

    async def fake_finish_main(**kwargs):
        return {"ok": True, "queued": True, **kwargs}

    monkeypatch.setattr(control_imports, "db", FakeDb())
    monkeypatch.setattr(control_imports, "_finish_function", lambda _importer: fake_finish_main)

    finalize_result_map = await finalize_import_run("run_claims", {})

    assert finalize_result_map["run_id"] == "run_claims"
    update_values = executed_statements[1].compile().params
    assert update_values["status"] == "finalizing"
    assert update_values["import_id"] == "20260603"
    assert update_values["metrics"]["finalize"]["run_id"] == "run_claims"


@pytest.mark.parametrize(
    ("importer", "module_name"),
    [
        ("claims-pricing", "process.claims_pricing"),
        ("claims-procedures", "process.claims_pricing"),
        ("drug-claims", "process.drug_claims"),
        ("provider-quality", "process.provider_quality"),
        ("partd-formulary-network", "process.partd_formulary_network"),
        ("pharmacy-license", "process.pharmacy_license"),
        ("mrf", "process.initial"),
    ],
)
def test_finish_function_resolves_each_supported_importer(importer, module_name):
    assert control_imports._finish_function(importer) is importlib.import_module(module_name).finish_main


def test_finish_function_rejects_unsupported_importer():
    with pytest.raises(ValueError, match="does not support finalize"):
        control_imports._finish_function("unsupported")


def test_mrf_finish_params_keep_manifest_without_worker_run_id():
    observed = control_imports._finish_params_for(
        "mrf",
        {"run_id": "run_mrf", "params": {}},
        {
            "import_id": "test-import",
            "manifest_path": "/tmp/test-manifest.json",
        },
    )

    assert observed == {
        "import_id": "test-import",
        "test_mode": False,
        "manifest_path": "/tmp/test-manifest.json",
    }


@pytest.mark.asyncio
async def test_control_importers_endpoint(monkeypatch):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")
    monkeypatch.setattr(
        control,
        "importer_registry",
        lambda: [{"name": "ptg", "engine": "healthcare-mrf-api"}],
    )

    response = await control.control_importers(authed_request())
    payload = json.loads(response.body)

    assert payload == {"items": [{"name": "ptg", "engine": "healthcare-mrf-api"}], "next_cursor": None}


_FULL_PROVIDER_DIRECTORY_RESOURCE_SURFACE = [
    "InsurancePlan",
    "PractitionerRole",
    "Practitioner",
    "Organization",
    "Location",
    "HealthcareService",
    "OrganizationAffiliation",
    "Endpoint",
]
_UHC_PROVIDER_DIRECTORY_RESOURCE_SURFACE = [
    "InsurancePlan",
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
]


def test_provider_directory_source_catalog_exposes_all_reviewed_sources(monkeypatch):
    """Expose every reviewed source while preserving execution fences."""
    monkeypatch.delenv("HLTHPRT_PROVIDER_DIRECTORY_SOURCE_WORKER_ROUTES_JSON", raising=False)
    catalog = provider_directory_source_catalog()
    runnable_items = [entry for entry in catalog["items"] if entry["runnable"]]
    nonrunnable_items = [entry for entry in catalog["items"] if not entry["runnable"]]

    assert (
        catalog["entry_count"],
        catalog["runnable_count"],
        catalog["profile_source_count"],
    ) == (148, 135, 134)
    assert len(catalog["catalog_digest"]) == 64
    assert len(runnable_items) == 135
    assert {entry["entry_id"] for entry in runnable_items if not entry["profile_enabled"]} == {
        "vsp-provider-directory",
    }
    assert all(entry["supported_resources"] == entry["resources"] for entry in runnable_items)
    assert len(nonrunnable_items) == 13
    probe_items = [entry for entry in nonrunnable_items if entry["classification"] == "probe_only"]
    assert len(probe_items) == 12
    probe_by_id = {entry["entry_id"]: entry for entry in probe_items}
    runnable_by_id = {entry["entry_id"]: entry for entry in runnable_items}
    assert runnable_by_id["anthem-provider-directory"]["resources"] == _FULL_PROVIDER_DIRECTORY_RESOURCE_SURFACE[:-1]
    assert probe_by_id["capital-blue-cross"]["resources"] == []
    assert probe_by_id["capital-blue-cross"]["supported_resources"] == _FULL_PROVIDER_DIRECTORY_RESOURCE_SURFACE
    assert len(runnable_by_id["devoted-health"]["resources"]) == 7
    assert len(runnable_by_id["simpra-advantage"]["resources"]) == 6
    assert len(runnable_by_id["san-bernardino-county-dbh"]["resources"]) == 8
    assert len(runnable_by_id["san-mateo-county-bhrs"]["resources"]) == 8
    assert probe_by_id["uhc-provider-files"]["resources"] == []
    assert probe_by_id["uhc-provider-files"]["profile_enabled"] is False
    assert runnable_by_id["uhc"]["resource_profile"] == "A6"
    assert runnable_by_id["uhc"]["profile_enabled"] is True
    assert runnable_by_id["uhc"]["resources"] == _UHC_PROVIDER_DIRECTORY_RESOURCE_SURFACE
    michigan = runnable_by_id["michigan"]
    assert michigan["resource_profile"] == "M5"
    assert (
        michigan["resources"]
        == michigan["supported_resources"]
        == [
            "Location",
            "Organization",
            "OrganizationAffiliation",
            "Practitioner",
            "PractitionerRole",
        ]
    )
    assert probe_by_id["scan"]["resources"] == []
    assert probe_by_id["scan"]["supported_resources"] == _FULL_PROVIDER_DIRECTORY_RESOURCE_SURFACE
    assert {entry["entry_id"] for entry in runnable_items} >= {
        "aetna-commercial-medicare",
        "anthem-provider-directory",
        "alohr",
        "caresource",
        "molina",
        "pacificsource",
    }


def test_delta_catalog_exposes_bounded_observations(monkeypatch):
    monkeypatch.delenv("HLTHPRT_PROVIDER_DIRECTORY_SOURCE_WORKER_ROUTES_JSON", raising=False)
    delta = next(
        entry
        for entry in provider_directory_source_catalog()["items"]
        if entry["entry_id"] == "delta-dental-provider-directory"
    )

    assert delta["source_ids"] == ["delta-dental-national-finder"]
    assert delta["classification"] == "observation"
    assert delta["runnable"] is False
    assert delta["profile_enabled"] is False
    assert delta["resource_profile"] is None
    assert delta["resources"] == delta["supported_resources"] == []
    assert "bounded office observations" in delta["coverage_warning"]
    assert "complete directory" in delta["coverage_warning"]


def test_provider_directory_catalog_enables_cms_profile_source():
    cms = next(entry for entry in provider_directory_source_catalog()["items"] if entry["entry_id"] == "cms-npd")

    assert cms["source_ids"] == ["cms-npd"]
    assert cms["resource_profile"] == "R8"
    assert cms["resources"] == _FULL_PROVIDER_DIRECTORY_RESOURCE_SURFACE
    assert cms["profile_enabled"] is True
    assert cms["runnable"] is True


def test_uhc_catalog_enables_postal_partition_import():
    """The postal ZIP+4 partition route makes the six UHC families runnable."""
    uhc_entry = next(entry for entry in provider_directory_source_catalog()["items"] if entry["entry_id"] == "uhc")
    six_families = [
        "InsurancePlan",
        "Location",
        "Organization",
        "OrganizationAffiliation",
        "Practitioner",
        "PractitionerRole",
    ]

    assert uhc_entry["resources"] == six_families
    assert uhc_entry["runnable"] is True
    assert uhc_entry["supported_resources"] == six_families


@pytest.mark.asyncio
async def test_control_provider_directory_sources_endpoint(monkeypatch):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")
    session = types.SimpleNamespace(copy_to_table=True, execute=AsyncMock(), fetchval=AsyncMock(return_value=None))

    @asynccontextmanager
    async def transaction():
        yield session

    monkeypatch.setattr(control.db, "transaction", transaction)
    enriched_catalog_map = {
        "catalog_digest": "a" * 64,
        "items": [{"entry_id": "example", "outcome_summary": {}}],
    }
    catalog_reader = AsyncMock(return_value=enriched_catalog_map)
    monkeypatch.setattr(
        control,
        "provider_directory_control_catalog",
        catalog_reader,
    )
    response = await control.control_provider_directory_sources(authed_request())

    assert json.loads(response.body) == enriched_catalog_map
    catalog_reader.assert_awaited_once_with(editions=(), allow_optional_fallback=False)
    assert str(session.execute.await_args.args[0]) == "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"


@pytest.mark.asyncio
async def test_control_ptg_parse_toc_preview_endpoint(monkeypatch):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")
    to_thread_calls = []
    monkeypatch.setattr(
        control,
        "parse_ptg_toc_preview",
        lambda _payload: {"status": "parsed", "counts": {"entries": 1}, "items": []},
    )

    async def fake_to_thread(func, payload):
        to_thread_calls.append(func)
        return func(payload)

    monkeypatch.setattr(control.asyncio, "to_thread", fake_to_thread)
    request = authed_request(json={"toc": {}})

    response = await control.control_ptg_parse_toc_preview(request)
    payload = json.loads(response.body)

    assert payload["status"] == "parsed"
    assert to_thread_calls == [control.parse_ptg_toc_preview]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("request_generation", "expected_generation"),
    (
        (None, "shared_blocks_v3"),
        ("shared_blocks_v4", "shared_blocks_v4"),
    ),
)
async def test_control_ptg_source_snapshot_attest_endpoint(
    monkeypatch,
    request_generation,
    expected_generation,
):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")
    calls = []

    async def fake_attest(**kwargs):
        calls.append(kwargs)
        return {
            "status": "attested",
            "snapshot_id": kwargs["snapshot_id"],
            "report_digest": "a" * 64,
        }

    monkeypatch.setattr(control, "record_candidate_audit_attestation", fake_attest)
    audit_report_map = {"schema_version": 2, "status": "pass"}
    request_by_field = {
        "snapshot_id": "snap_new",
        "source_key": "source_a",
        "plan_id": "12-3456789",
        "plan_market_type": "group",
        "report": audit_report_map,
    }
    if request_generation is not None:
        request_by_field["storage_generation"] = request_generation
    response = await control.control_ptg_source_snapshot_attest(authed_request(json=request_by_field))
    response_by_field = json.loads(response.body)

    assert response.status == 200
    assert response_by_field["status"] == "attested"
    assert calls == [
        {
            "snapshot_id": "snap_new",
            "source_key": "source_a",
            "plan_id": "12-3456789",
            "plan_market_type": "group",
            "storage_generation": expected_generation,
            "report": audit_report_map,
        }
    ]


@pytest.mark.asyncio
async def test_control_ptg_source_snapshot_promote_endpoint(monkeypatch):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")
    calls = []

    async def fake_promote(**kwargs):
        calls.append(kwargs)
        return {
            "source_key": kwargs["source_key"],
            "snapshot_id": kwargs["snapshot_id"],
            "previous_snapshot_id": kwargs["expected_current_snapshot_id"],
            "plan_source_count": 2,
        }

    monkeypatch.setattr(control, "promote_ptg2_source_snapshot", fake_promote)
    request = authed_request(
        json={
            "source_key": "source_a",
            "snapshot_id": "snap_new",
            "expected_current_snapshot_id": "snap_old",
        }
    )

    response = await control.control_ptg_source_snapshot_promote(request)
    response_by_field = json.loads(response.body)

    assert response.status == 200
    assert response_by_field["snapshot_id"] == "snap_new"
    assert response_by_field["previous_snapshot_id"] == "snap_old"
    assert calls == [
        {
            "source_key": "source_a",
            "snapshot_id": "snap_new",
            "expected_current_snapshot_id": "snap_old",
            "expected_audit_only_attestation_digest": None,
            "rollback_owner_id": None,
        }
    ]


@pytest.mark.asyncio
async def test_control_ptg_source_snapshot_promote_threads_reviewed_hold_digest(
    monkeypatch,
):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")
    promote = AsyncMock(return_value={"status": "promoted"})
    monkeypatch.setattr(control, "promote_ptg2_source_snapshot", promote)
    approval_digest = "ab" * 32

    response = await control.control_ptg_source_snapshot_promote(
        authed_request(
            json={
                "source_key": "source_a",
                "snapshot_id": "snap_new",
                "expected_audit_only_attestation_digest": approval_digest,
                "rollback_owner_id": "reviewed-op-1",
            }
        )
    )

    assert response.status == 200
    assert promote.await_args.kwargs == {
        "source_key": "source_a",
        "snapshot_id": "snap_new",
        "expected_current_snapshot_id": None,
        "expected_audit_only_attestation_digest": approval_digest,
        "rollback_owner_id": "reviewed-op-1",
    }


@pytest.mark.asyncio
async def test_control_ptg_source_snapshot_promote_maps_hold_conflict(monkeypatch):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")
    promote = AsyncMock(
        side_effect=control.SourceSnapshotConflict("candidate audit-only approval digest does not match")
    )
    monkeypatch.setattr(control, "promote_ptg2_source_snapshot", promote)

    with pytest.raises(control.SanicException) as exc_info:
        await control.control_ptg_source_snapshot_promote(
            authed_request(
                json={
                    "source_key": "source_a",
                    "snapshot_id": "snap_new",
                    "expected_audit_only_attestation_digest": "ab" * 32,
                }
            )
        )

    assert exc_info.value.status_code == 409


def _assert_address_refresh_calls(
    promote_calls: list[dict[str, object]],
    import_calls: list[dict[str, object]],
) -> None:
    assert promote_calls == [
        {
            "source_key": "source_a",
            "snapshot_id": "snap_new",
            "expected_current_snapshot_id": "snap_old",
            "expected_audit_only_attestation_digest": None,
            "rollback_owner_id": None,
        }
    ]
    assert import_calls == [
        {
            "run_id": None,
            "importer": "entity-address-unified",
            "params": {
                "test_mode": True,
                "limit_per_source": 25,
                "publish": True,
                "refresh_mode": "full",
                "trigger_source_key": "source_a",
                "trigger_snapshot_id": "snap_new",
            },
            "idempotency_key": "idem-refresh",
            "triggered_by": "ptg_source_snapshot_promote",
            "schedule_id": None,
            "subscription_id": None,
            "import_id": None,
        }
    ]


@pytest.mark.asyncio
async def test_control_ptg_source_snapshot_promote_endpoint_can_enqueue_address_refresh(monkeypatch):
    """Verify control ptg source snapshot promote endpoint can enqueue address refresh."""
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")
    promote_calls = []
    import_calls = []

    async def fake_promote(**kwargs):
        promote_calls.append(kwargs)
        return {
            "source_key": kwargs["source_key"],
            "snapshot_id": kwargs["snapshot_id"],
            "previous_snapshot_id": kwargs["expected_current_snapshot_id"],
            "plan_source_count": 2,
        }

    async def fake_create_import_run(response_by_field):
        import_calls.append(response_by_field)
        return {
            "run_id": "run_refresh",
            "importer": response_by_field["importer"],
            "params": response_by_field["params"],
        }, True

    monkeypatch.setattr(control, "promote_ptg2_source_snapshot", fake_promote)
    monkeypatch.setattr(control, "create_import_run", fake_create_import_run)
    request = authed_request(
        json={
            "source_key": "source_a",
            "snapshot_id": "snap_new",
            "expected_current_snapshot_id": "snap_old",
            "refresh_addresses": True,
            "address_refresh": {
                "idempotency_key": "idem-refresh",
                "test_mode": True,
                "limit_per_source": 25,
                "publish": True,
            },
        }
    )

    response = await control.control_ptg_source_snapshot_promote(request)
    response_by_field = json.loads(response.body)

    assert response.status == 200
    assert response_by_field["snapshot_id"] == "snap_new"
    assert response_by_field["address_refresh"]["created"] is True
    assert response_by_field["address_refresh"]["run"]["run_id"] == "run_refresh"
    _assert_address_refresh_calls(promote_calls, import_calls)


@pytest.mark.asyncio
async def test_control_ptg_source_snapshot_promote_endpoint_maps_stale_pointer_to_conflict(monkeypatch):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")

    async def fake_promote(**_kwargs):
        raise control.SourceSnapshotConflict("current source snapshot changed")

    monkeypatch.setattr(control, "promote_ptg2_source_snapshot", fake_promote)

    with pytest.raises(control.SanicException) as exc_info:
        await control.control_ptg_source_snapshot_promote(
            authed_request(json={"source_key": "source_a", "snapshot_id": "snap_new"})
        )

    assert exc_info.value.status_code == 409


@pytest.mark.asyncio
async def test_control_ptg_source_snapshot_promote_rejects_held_attestation(
    monkeypatch,
):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")
    address_refresh = AsyncMock()

    async def reject_held_attestation(**_kwargs):
        raise ValueError("candidate audit attestation is held for audit-only review")

    monkeypatch.setattr(
        control,
        "promote_ptg2_source_snapshot",
        reject_held_attestation,
    )
    monkeypatch.setattr(control, "create_import_run", address_refresh)

    with pytest.raises(control.SanicException) as exc_info:
        await control.control_ptg_source_snapshot_promote(
            authed_request(
                json={
                    "source_key": "source_a",
                    "snapshot_id": "snap_new",
                    "refresh_addresses": True,
                }
            )
        )

    assert exc_info.value.status_code == 400
    assert "held for audit-only review" in str(exc_info.value)
    address_refresh.assert_not_awaited()


@pytest.mark.asyncio
async def test_control_ptg_source_snapshot_remove_plan_endpoint(monkeypatch):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")
    calls = []

    async def fake_remove_plan(**kwargs):
        calls.append(kwargs)
        return {"snapshot_id": kwargs["snapshot_id"], "source_key": kwargs["source_key"], "removable": True}

    monkeypatch.setattr(
        control,
        "build_source_snapshot_remove_plan",
        fake_remove_plan,
    )

    response = await control.control_ptg_source_snapshot_remove_plan(
        authed_request(json={"snapshot_id": "snap_old", "source_key": "source_a"})
    )
    payload = json.loads(response.body)

    assert response.status == 200
    assert payload["removable"] is True
    assert calls == [{"snapshot_id": "snap_old", "source_key": "source_a"}]


@pytest.mark.asyncio
async def test_control_ptg_source_snapshot_remove_endpoint(monkeypatch):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")
    calls = []

    async def fake_remove(**kwargs):
        calls.append(kwargs)
        return {"snapshot_id": kwargs["snapshot_id"], "source_key": kwargs["source_key"], "executed": True}

    monkeypatch.setattr(control, "remove_ptg2_source_snapshot", fake_remove)

    response = await control.control_ptg_source_snapshot_remove(
        authed_request(json={"snapshot_id": "snap_old", "source_key": "source_a"})
    )
    payload = json.loads(response.body)

    assert response.status == 200
    assert payload["executed"] is True
    assert calls == [{"snapshot_id": "snap_old", "source_key": "source_a"}]


@pytest.mark.asyncio
async def test_control_ptg_v4_failed_layout_recovery_plan_endpoint(monkeypatch):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")
    calls = []

    async def fake_plan(**kwargs):
        calls.append(kwargs)
        return {
            "snapshot_key": kwargs["snapshot_key"],
            "plan_digest": "a" * 64,
            "executable": True,
        }

    monkeypatch.setattr(
        v4_recovery_control,
        "plan_ptg2_v4_recovery",
        fake_plan,
    )
    response = await v4_recovery_control.control_v4_recovery_plan(
        authed_request(
            json={
                "snapshot_id": "ptg2:202607:test",
                "import_run_id": "ptg2:test-run",
                "snapshot_key": 491,
            }
        )
    )
    response_by_field = json.loads(response.body)

    assert response.status == 200
    assert response_by_field["executable"] is True
    assert calls == [
        {
            "snapshot_id": "ptg2:202607:test",
            "import_run_id": "ptg2:test-run",
            "snapshot_key": 491,
        }
    ]


@pytest.mark.asyncio
async def test_control_ptg_v4_failed_layout_recover_endpoint(monkeypatch):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")
    calls = []

    async def fake_recover(**kwargs):
        calls.append(kwargs)
        return {
            "snapshot_key": kwargs["snapshot_key"],
            "executed": True,
        }

    monkeypatch.setattr(
        v4_recovery_control,
        "recover_ptg2_v4_layout",
        fake_recover,
    )
    response = await v4_recovery_control.control_v4_recover(
        authed_request(
            json={
                "snapshot_id": "ptg2:202607:test",
                "import_run_id": "ptg2:test-run",
                "snapshot_key": 491,
                "expected_plan_digest": "a" * 64,
            }
        )
    )
    response_by_field = json.loads(response.body)

    assert response.status == 200
    assert response_by_field["executed"] is True
    assert calls == [
        {
            "snapshot_id": "ptg2:202607:test",
            "import_run_id": "ptg2:test-run",
            "snapshot_key": 491,
            "expected_plan_digest": "a" * 64,
        }
    ]


@pytest.mark.asyncio
async def test_control_ptg_v4_failed_layout_recovery_maps_conflict(monkeypatch):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")

    async def fake_plan(**_kwargs):
        raise v4_recovery_control.PTG2V4RecoveryConflict("ownership changed")

    monkeypatch.setattr(
        v4_recovery_control,
        "plan_ptg2_v4_recovery",
        fake_plan,
    )

    with pytest.raises(control.SanicException) as exc_info:
        await v4_recovery_control.control_v4_recovery_plan(
            authed_request(
                json={
                    "snapshot_id": "ptg2:202607:test",
                    "import_run_id": "ptg2:test-run",
                    "snapshot_key": 491,
                }
            )
        )

    assert exc_info.value.status_code == 409


@pytest.mark.asyncio
async def test_control_ptg_v4_recovery_plan_maps_bad_request(monkeypatch):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")

    async def fake_plan(**_kwargs):
        raise ValueError("invalid target")

    monkeypatch.setattr(
        v4_recovery_control,
        "plan_ptg2_v4_recovery",
        fake_plan,
    )

    with pytest.raises(BadRequest, match="invalid target"):
        await v4_recovery_control.control_v4_recovery_plan(authed_request(json={"snapshot_key": 0}))


@pytest.mark.parametrize(
    ("raised_error", "expected_status"),
    (
        (
            v4_recovery_control.PTG2V4RecoveryConflict("ownership changed"),
            409,
        ),
        (ValueError("invalid digest"), 400),
    ),
)
@pytest.mark.asyncio
async def test_control_ptg_v4_recover_maps_failures(
    monkeypatch,
    raised_error: Exception,
    expected_status: int,
) -> None:
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")

    async def fake_recover(**_kwargs):
        raise raised_error

    monkeypatch.setattr(
        v4_recovery_control,
        "recover_ptg2_v4_layout",
        fake_recover,
    )

    with pytest.raises(control.SanicException) as exc_info:
        await v4_recovery_control.control_v4_recover(authed_request(json={"expected_plan_digest": "bad"}))

    assert exc_info.value.status_code == expected_status


@pytest.mark.asyncio
async def test_control_ptg_source_snapshot_retire_endpoint(monkeypatch):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")
    calls = []

    async def fake_retire(**kwargs):
        calls.append(kwargs)
        return {"snapshot_id": kwargs["snapshot_id"], "source_key": kwargs["source_key"], "retired": True}

    monkeypatch.setattr(control, "retire_ptg2_source_snapshot", fake_retire)

    response = await control.control_ptg_source_snapshot_retire(
        authed_request(json={"snapshot_id": "snap_live", "source_key": "source_a"})
    )
    payload = json.loads(response.body)

    assert response.status == 200
    assert payload["retired"] is True
    assert calls == [{"snapshot_id": "snap_live", "source_key": "source_a"}]


@pytest.mark.asyncio
async def test_control_create_import_returns_created(monkeypatch):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")

    async def fake_create(payload):
        return {"run_id": "run_1", "importer": payload["importer"], "status": "queued"}, True

    monkeypatch.setattr(control, "create_import_run", fake_create)
    request = authed_request(json={"importer": "ptg"})

    response = await control.control_create_import(request)
    payload = json.loads(response.body)

    assert response.status == 201
    assert payload["run_id"] == "run_1"
    assert payload["status"] == "queued"


@pytest.mark.asyncio
async def test_control_create_import_returns_conflict_for_duplicate(monkeypatch):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")

    async def fake_create(_payload):
        return {"run_id": "run_existing", "status": "queued"}, False

    monkeypatch.setattr(control, "create_import_run", fake_create)
    request = authed_request(json={"importer": "ptg"})

    response = await control.control_create_import(request)
    payload = json.loads(response.body)

    assert response.status == 409
    assert payload["run_id"] == "run_existing"


@pytest.mark.asyncio
async def test_control_list_imports_uses_cursor_list_envelope(monkeypatch):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")
    calls = []

    async def fake_list_import_runs_page(**kwargs):
        calls.append(kwargs)
        return {"items": [{"run_id": "run_1", "status": "queued"}], "next_cursor": "cursor_2"}

    monkeypatch.setattr(control, "list_import_runs_page", fake_list_import_runs_page)
    request = authed_request(
        args={
            "limit": "1",
            "cursor": "cursor_1",
            "retry_of_run_id": "run_parent",
        }
    )

    response = await control.control_list_imports(request)
    response_payload = json.loads(response.body)

    assert response.status == 200
    assert response_payload == {
        "items": [{"run_id": "run_1", "status": "queued"}],
        "next_cursor": "cursor_2",
    }
    assert calls == [
        {
            "status": None,
            "importer": None,
            "retry_of_run_id": "run_parent",
            "limit": 1,
            "cursor": "cursor_1",
        }
    ]


@pytest.mark.asyncio
async def test_control_cancel_import_returns_accepted(monkeypatch):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")

    async def fake_cancel(run_id):
        return {"run_id": run_id, "status": "canceling"}

    monkeypatch.setattr(control, "request_cancel", fake_cancel)

    response = await control.control_cancel_import(authed_request(), "run_1")
    payload = json.loads(response.body)

    assert response.status == 202
    assert payload == {"run_id": "run_1", "status": "canceling"}


@pytest.mark.asyncio
async def test_control_finalize_import_returns_accepted(monkeypatch):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")

    async def fake_finalize(run_id, payload):
        return {"run_id": run_id, "status": "finalizing", "params": payload}

    monkeypatch.setattr(control, "finalize_import_run", fake_finalize)

    response = await control.control_finalize_import(authed_request(json={"import_id": "20260603"}), "run_1")
    payload = json.loads(response.body)

    assert response.status == 202
    assert payload == {"run_id": "run_1", "status": "finalizing", "params": {"import_id": "20260603"}}


@pytest.mark.asyncio
async def test_control_attestation_requires_report_object(monkeypatch):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")

    with pytest.raises(BadRequest, match="report must be an object"):
        await control.control_ptg_source_snapshot_attest(authed_request(json={"report": []}))


@pytest.mark.asyncio
async def test_control_import_lookup_and_cancel_return_not_found(monkeypatch):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")
    monkeypatch.setattr(control, "get_import_run", AsyncMock(return_value=None))
    monkeypatch.setattr(control, "request_cancel", AsyncMock(return_value=None))

    with pytest.raises(NotFound, match="import run not found"):
        await control.control_get_import(authed_request(), "run_missing")
    with pytest.raises(NotFound, match="import run not found"):
        await control.control_cancel_import(authed_request(), "run_missing")

    get_import_result = AsyncMock(return_value={"run_id": "run_present"})
    monkeypatch.setattr(control, "get_import_run", get_import_result)
    present_response = await control.control_get_import(
        authed_request(),
        "run_present",
    )
    assert present_response.status == 200


@pytest.mark.asyncio
async def test_control_retry_covers_missing_and_existing_run(monkeypatch):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")
    retry_result = AsyncMock(return_value=None)
    monkeypatch.setattr(control, "retry_import_run", retry_result)

    with pytest.raises(NotFound, match="import run not found"):
        await control.control_retry_import(
            authed_request(json={}),
            "run_missing",
        )

    retry_result.return_value = ({"run_id": "run_retry"}, False)
    retry_response = await control.control_retry_import(
        authed_request(json={}),
        "run_existing",
    )
    assert retry_response.status == 409


@pytest.mark.asyncio
async def test_control_finalize_missing_run_returns_not_found(monkeypatch):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")
    monkeypatch.setattr(
        control,
        "finalize_import_run",
        AsyncMock(return_value=None),
    )

    with pytest.raises(NotFound, match="import run not found"):
        await control.control_finalize_import(
            authed_request(json={}),
            "run_missing",
        )


def test_address_refresh_payload_rejects_scalar_and_inherits_parent_option():
    with pytest.raises(ValueError, match="address_refresh must be an object"):
        control._ptg_source_snapshot_refresh_payload(
            {"address_refresh": "yes"},
            source_key="source-a",
            snapshot_id="snapshot-a",
        )

    refresh_payload = control._ptg_source_snapshot_refresh_payload(
        {"address_refresh": {}, "test_mode": True},
        source_key="source-a",
        snapshot_id="snapshot-a",
    )
    assert refresh_payload["params"]["test_mode"] is True


def test_request_id_falls_back_to_request_attribute():
    request = types.SimpleNamespace(headers={}, id="request-fallback")
    assert control._request_id(request) == "request-fallback"


@pytest.fixture
def delta_observation_params():
    from process.delta_dental_directory_json import SOURCE_ENDPOINT, SOURCE_ID
    from process.delta_dental_directory_worker import OBSERVATION_FLAG

    return {
        OBSERVATION_FLAG: True,
        "source_ids": [SOURCE_ID],
        "provider_directory_endpoint_scope": SOURCE_ENDPOINT,
        "probe": False,
        "import_resources": False,
    }


def test_delta_observation_uses_independent_scoped_admission(monkeypatch, delta_observation_params):
    monkeypatch.setenv("HLTHPRT_PROVIDER_DIRECTORY_MAX_ACTIVE", "1")
    ordinary = _provider_directory_active_run("run_a", "pdfhir_a", "https://example.test/fhir")
    other = _provider_directory_acquisition_params("pdfhir_b", "https://example.test/other")
    delta_run_by_field = {"run_id": "run_delta", "params": delta_observation_params}
    blocking = control_imports._provider_directory_blocking_run

    assert blocking(delta_observation_params, [ordinary]) is None
    assert blocking(other, [delta_run_by_field]) is None
    assert blocking(delta_observation_params, [ordinary, delta_run_by_field]) == delta_run_by_field
    assert blocking(other, [delta_run_by_field, ordinary]) == ordinary
    assert blocking({"source_ids": []}, [delta_run_by_field]) == delta_run_by_field
    unknown_run_by_field = {"run_id": "run_unknown", "params": {"source_ids": []}}
    assert blocking(delta_observation_params, [unknown_run_by_field]) == unknown_run_by_field


@pytest.mark.parametrize(
    "alterations",
    [
        {"import_resources": True},
        {"probe": True},
        {"seed_only": True},
        {"source_ids": ["delta-dental-national-finder", "pdfhir_other"]},
        {"provider_directory_endpoint_scope": "https://example.test/fhir"},
        {"delta_dental_directory_observation": False},
        {"delta_dental_observed_review_id": "a" * 32},
        {"provider_directory_serving_operation": "recover"},
        {"provider_directory_profile_contract_id": "mixed"},
        {
            "provider_directory_acquisition_strategy": control_imports._PROVIDER_DIRECTORY_CURRENT_VERSION_CENSUS_STRATEGY
        },
        {"provider_directory_census_cutoff": "2026-01-01T00:00:00Z"},
    ],
)
def test_malformed_delta_observation_remains_exclusive(delta_observation_params, alterations):
    requested_by_field = {**delta_observation_params, **alterations}
    assert control_imports._provider_directory_operation(requested_by_field)[0] == (
        control_imports._PROVIDER_DIRECTORY_EXCLUSIVE
    )
    active = _provider_directory_active_run("run_a", "pdfhir_a", "https://example.test/fhir")
    assert control_imports._provider_directory_blocking_run(requested_by_field, [active]) == active
    invalid_run_by_field = {"run_id": "run_invalid", "params": requested_by_field}
    assert (
        control_imports._provider_directory_blocking_run(active["params"], [invalid_run_by_field])
        == invalid_run_by_field
    )


@pytest.fixture
def delta_publication_params(delta_observation_params):
    from process.delta_dental_directory_producer import REVIEW_FIELD, TASK_FLAG
    from process.delta_dental_directory_worker import OBSERVATION_FLAG

    return {
        **{key: field for key, field in delta_observation_params.items() if key != OBSERVATION_FLAG},
        TASK_FLAG: True,
        REVIEW_FIELD: "a" * 32,
    }


def test_reviewed_delta_publication_conflicts_only_with_matching_scope(
    delta_observation_params, delta_publication_params
):
    endpoint = delta_publication_params["provider_directory_endpoint_scope"]
    ordinary = _provider_directory_active_run("run_a", "pdfhir_a", "https://example.test/fhir")
    alias = _provider_directory_active_run("run_alias", "pdfhir_alias", endpoint)
    observation_by_field = {"run_id": "run_delta", "params": delta_observation_params}
    publisher_by_field = {"run_id": "run_publish", "params": delta_publication_params}
    unknown_by_field = {"run_id": "run_unknown", "params": {}}
    blocking = control_imports._provider_directory_blocking_run

    assert blocking(delta_publication_params, [ordinary]) is None
    assert blocking(ordinary["params"], [publisher_by_field]) is None
    assert blocking(delta_publication_params, [observation_by_field]) == observation_by_field
    assert blocking(delta_observation_params, [publisher_by_field]) == publisher_by_field
    assert blocking(delta_publication_params, [alias]) == alias
    assert blocking(alias["params"], [publisher_by_field]) == publisher_by_field
    assert blocking(delta_publication_params, [unknown_by_field]) == unknown_by_field
    assert blocking({}, [publisher_by_field]) == publisher_by_field


@pytest.mark.parametrize(
    "alterations",
    [
        {"delta_dental_observed_dataset": False},
        {"delta_dental_observed_review_id": "malformed"},
        {"delta_dental_directory_observation": True},
        {"publish_artifacts": True},
        {"provider_directory_serving_generation": None},
        {"provider_directory_profile_generation": None},
    ],
)
def test_malformed_delta_publication_remains_exclusive(delta_publication_params, alterations):
    requested_by_field = {**delta_publication_params, **alterations}
    ordinary = _provider_directory_active_run("run_a", "pdfhir_a", "https://example.test/fhir")
    invalid_by_field = {"run_id": "run_invalid", "params": requested_by_field}
    assert control_imports._provider_directory_blocking_run(requested_by_field, [ordinary]) == ordinary
    assert control_imports._provider_directory_blocking_run(ordinary["params"], [invalid_by_field]) == invalid_by_field
