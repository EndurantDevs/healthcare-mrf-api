# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

import asyncio
import base64
import datetime as dt
import hashlib
import json
import logging
import os
import re
import shutil
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import click
import redis
from arq import create_pool
from arq.constants import (
    in_progress_key_prefix,
    job_key_prefix,
    result_key_prefix,
    retry_key_prefix,
)
from arq.jobs import deserialize_job as arq_deserialize_job
from redis.exceptions import WatchError
from sqlalchemy import and_, cast, insert, literal, or_, select, text, update
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.exc import IntegrityError

from api import control_failed_worker_arq as failed_worker_arq
from api import plan_pricing_build_admission as factor_admission
from api import provider_directory_cms_registry_stop as cms_registry_stop
from api.care_compare_serving import CMS_STAR_RATINGS_CONTROL_ADAPTER
from api.cigna_collection_worker import (
    _locked_ptg_source_replay,
    recheck_collection_attempt,
    recheck_collection_replay,
    require_collection_request_match,
)
from api.control_imports_profiles import PROFILE_SOURCES as _PROFILE_SOURCES
from api.control_imports_profiles import (
    STATE_PROFILE_CANCELABLE_IMPORTERS,
    STATE_PROFILE_JOB_ADAPTERS,
    STATE_PROFILE_PROVIDER_IMPORTERS,
)
from api.control_plan_pricing_em_attribution import (
    ADAPTER as EM_ATTRIBUTION_ADAPTER,
)
from api.control_plan_pricing_em_attribution import (
    IMPORTER as EM_ATTRIBUTION_IMPORTER,
)
from api.control_plan_pricing_em_attribution import (
    em_attribution_registry_entry,
    validate_em_attribution_params,
)
from api.control_ptg_candidate_audit import (
    is_parallel_ptg_candidate_audit_allowed,
    wave_fenced_importer_conflict,
)
from api.control_workers import (
    _enqueue_nucc_run,
    _request_nucc_cancel,
    exact_worker_presence,
)
from api.plan_pricing_projection_completion import has_durable_factor_phase, settle_pending_pricing_run
from api.plan_pricing_worker_policy import projection_registry_entry
from api.scoped_catalog_publisher_worker import request_cancel as request_catalog_stop
from db.models import ImportRun, PTG2ImportRun, PTG2Snapshot, db
from process import mrf_discovery_acquisition_guard as mrf_acquisition
from process import plan_pricing_admission as pricing_admission
from process.cms_npd_typed_schema import CONTROL_ADAPTER as CMS_NPD_CONTROL_ADAPTER
from process.control_cancel import (
    _cancel_attempt_pair,
    _cancel_progress_by_name,
    _cancel_state_by_name,
    cancel_attempt_statement,
    has_committed_code_sets_cancel_reservation,
    has_terminalized_active_worker_cancel_signal,
    is_queued_code_sets_cancel,
    is_queued_code_sets_cancel_reserved,
    needs_active_worker_stop_proof,
)
from process.control_lifecycle import (
    _SOURCE_PROFILE_IMPORTERS_BY_MODULE,
    _where_no_places_handoff,
    _where_no_profile_handoff,
    acquire_control_run_worker_action_lock,
)
from process.hospital_hpt_registry import selected_hospital_hpt_registry
from process.hospital_price_runtime import (
    configured_resource_limits,
    hospital_price_artifact_store,
    locator_groups,
)
from process.import_status_events import enqueue_status_event, isoformat_utc
from process.live_progress import (
    enqueue_live_progress,
    estimate_payload_from_live,
    progress_payload_from_live,
    read_live_progress,
)
from process.places_zcta_handoff import HANDOFF_FORMAT, is_protected_places_publication_enabled
from process.plan_pricing_control import (
    DELIVERY_FIELD,
    PRICING_IMPORTERS,
    enqueue_ack_values,
    initial_delivery,
    preserve_delivery,
    require_pricing_replay,
)
from process.plan_pricing_control_transaction import admit_pricing_request
from process.provider_directory_fhir_census_contract import (
    ProviderDirectoryFHIRAcquisitionStrategy,
    is_retained_pagination_reset_allowed,
    require_retained_pagination_reset_policy,
    retained_pagination_ancestor_ids,
    retained_pagination_retry_params,
    retained_pagination_retry_parent,
)
from process.provider_directory_profile_selection import (
    ProviderDirectoryProfileSelectionError,
    validated_profile_execution,
)
from process.provider_directory_refresh_preset import (
    apply_provider_directory_refresh_preset,
)
from process.provider_directory_validated_publication_contract import (
    validated_publication_candidate_from_params,
)
from process.ptg_allowed_amount_blank import (
    ALLOWED_AMOUNT_BLANK_ERROR,
    allowed_amount_blank_metrics,
)
from process.ptg_frozen_control import normalize_protected_rate_params
from process.ptg_parts.cigna_toc_collection import COLLECTION_PROOF_PARAM
from process.ptg_parts.cigna_toc_dispatch import restore_collection_retry_proof, validated_collection_dispatch
from process.ptg_parts.frozen_rate_binding import (
    FROZEN_RATE_FILE_PROTECTED_FIELDS,
    protected_frozen_tuple_presence,
)
from process.ptg_parts.frozen_rate_binding_store import (
    insert_or_compare_frozen_binding,
    recheck_frozen_binding_on_connection,
)
from process.ptg_parts.frozen_rate_privacy import (
    frozen_private_scalar_values,
    has_frozen_private_evidence,
    redact_frozen_public_values,
)
from process.ptg_parts.ptg2_invalid_price_exclusion import (
    INVALID_PRICE_EXCLUSION_POLICY_FIELD,
)
from process.ptg_parts.ptg_source_attempt_actions import (
    record_source_attempt_event,
)
from process.ptg_parts.ptg_source_attempt_guard import (
    guard_source_attempt,
    require_source_attempt_capabilities,
    source_file_import_id_from_payload,
)
from process.ptg_parts.ptg_wave_admission_fence import (
    PTG_WAVE_FENCED_IMPORTERS,
    acquire_ptg_admission_lock,
    is_ptg_wave_owned_run,
    require_no_capacity_owning_wave,
    require_not_wave_owned_run,
)
from process.ptg_singleton_direct_control import (
    DIRECT_RATE_FILE_INTENT_SHA256_FIELD,
    DIRECT_RATE_FILE_PROTECTED_FIELDS,
    DIRECT_RATE_FILE_PUBLIC_MARKER,
    protected_singleton_direct_presence,
)
from process.redis_config import build_redis_settings
from process.scoped_catalog_handoff import has_catalog_handoff
from process.serialization import deserialize_job, serialize_job
from process.uhc_provider_file_admission import (
    validate_uhc_official_file_admission,
)

ENGINE_NAME = "healthcare-mrf-api"
ACTIVE_STATUSES = {"queued", "starting", "running", "finalizing", "canceling"}
TERMINAL_STATUSES = {"succeeded", "failed", "canceled", "dead_letter"}
ALL_STATUS_IDEMPOTENCY_IMPORTERS = frozenset(
    {
        "registry-publication-worker",
        "registry-cms-source-worker",
        "registry-ptg-source-worker",
        "registry-aca-source-worker",
        "registry-source-check",
        "registry-fhir-catalog-sync",
        "plan-pricing-projection",
        "plan-pricing-prewarm",
        "plan-pricing-em-distance",
        "ptg-provider-membership-projection",
        "plan-pricing-code-projection",
        EM_ATTRIBUTION_IMPORTER,
    }
)
STALE_WORKER_RECONCILIATION_IMPORTERS = ALL_STATUS_IDEMPOTENCY_IMPORTERS
TERMINAL_QUEUE_RESIDUE_IMPORTERS = STALE_WORKER_RECONCILIATION_IMPORTERS | {"ptg"}
STALE_WORKER_RECONCILIATION_MIN_AGE_SECONDS = 60
_STALE_WORKER_RECONCILIATION_FIELDS = frozenset(
    {
        "expected_importer",
        "expected_status",
        "expected_heartbeat_at",
        "expected_attempt_id",
        "expected_attempt_started_at",
    }
)
_TERMINAL_QUEUE_RESIDUE_FIELDS = frozenset({"expected_importer", "expected_status"})
_ARQ_EVIDENCE_KEY_PREFIXES = (
    ("job", job_key_prefix),
    ("retry", retry_key_prefix),
    ("in_progress", in_progress_key_prefix),
    ("result", result_key_prefix),
)
CANCEL_FLAG_TTL_SECONDS = 7 * 24 * 60 * 60
MAX_IMPORT_RUN_LIST_LIMIT = 200
MAX_TRIGGERED_BY_LENGTH = 32
_IMPORT_RUN_ENSURE_LOCK = asyncio.Lock()
_IMPORT_RUN_ADVISORY_LOCK_KEY = 44_706_101_200_001
logger = logging.getLogger(__name__)


class StaleWorkerReconciliationConflict(RuntimeError):
    """The exact active worker identity changed or still has live residue."""


class StaleWorkerReconciliationUnavailable(RuntimeError):
    """The worker absence proof could not be completed."""


@dataclass
class _ImportRunEnsureState:
    ensured: bool = False


_IMPORT_RUN_ENSURE_STATE = _ImportRunEnsureState()

_SINGLE_JOB_ADAPTERS: dict[str, dict[str, Any]] = {
    "plan-pricing-code-projection": {
        "queue": "arq:PTGCandidateAudit",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "api.plan_pricing_code_build",
        "target_function": "control_start",
        "job_prefix": "plan_pricing_code_projection",
    },
    "ptg-provider-membership-projection": {
        "queue": "arq:PTGCandidateAudit",
        "function": "control_single_job_start",
        "payload": "control_wrapped_kwargs",
        "target_module": "api.ptg_provider_membership_build",
        "target_function": "build_provider_membership_projection",
        "job_prefix": "ptg_provider_membership_projection",
    },
    "registry-source-check": {
        "queue": "arq:RegistrySourceCheck",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.registry_source_check",
        "target_function": "control_start",
        "job_prefix": "registry_source_check",
    },
    "registry-fhir-catalog-sync": {
        "queue": "arq:RegistryFHIRCatalogSync",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.registry_fhir_catalog_worker",
        "target_function": "control_start",
        "job_prefix": "registry_fhir_catalog_sync",
    },
    "registry-ptg-source-worker": {
        "queue": "arq:RegistryPTGSource",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.registry_ptg_source_worker",
        "target_function": "control_start",
        "job_prefix": "registry_ptg_source",
    },
    "registry-aca-source-worker": {
        "queue": "arq:RegistryACASource",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.registry_aca_source_worker",
        "target_function": "control_start",
        "job_prefix": "registry_aca_source",
    },
    "registry-publication-worker": {
        "queue": "arq:PTGCandidateAudit",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.registry_publication_worker",
        "target_function": "control_start",
        "job_prefix": "registry_publication",
    },
    "registry-cms-source-worker": {
        "queue": "arq:RegistryCMSSource",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.registry_cms_source_worker",
        "target_function": "control_start",
        "job_prefix": "registry_cms_source",
    },
    EM_ATTRIBUTION_IMPORTER: EM_ATTRIBUTION_ADAPTER,
    "ptg": {"queue": "arq:PTG", "function": "ptg_control_start", "payload": "ptg_control", "job_prefix": "ptg_start"},
    "ptg-candidate-audit": {
        "queue": "arq:PTGCandidateAudit",
        "function": "control_single_job_start",
        "payload": "control_wrapped_kwargs",
        "target_module": "process.ptg_candidate_audit",
        "target_function": "main",
        "job_prefix": "ptg_candidate_audit",
    },
    "plan-pricing-projection": {
        "queue": "arq:PTGCandidateAudit",
        "function": "control_single_job_start",
        "payload": "control_wrapped_kwargs",
        "target_module": "api.plan_pricing_projection",
        "target_function": "build_plan_pricing_projection",
        "job_prefix": "plan_pricing_projection",
    },
    "plan-pricing-prewarm": {
        "queue": "arq:PTGCandidateAudit",
        "function": "control_single_job_start",
        "payload": "control_wrapped_kwargs",
        "target_module": "api.plan_pricing_prewarm",
        "target_function": "prewarm_plan_pricing",
        "job_prefix": "plan_pricing_prewarm",
    },
    "plan-pricing-em-distance": {
        "queue": "arq:PTGCandidateAudit",
        "function": "control_single_job_start",
        "payload": "control_wrapped_kwargs",
        "target_module": "api.plan_pricing_em_distance_build",
        "target_function": "build_plan_pricing_em_distance",
        "job_prefix": "plan_pricing_em_distance",
    },
    "mrf": {"queue": "arq:MRF", "function": "init_file", "payload": "test_mode"},
    "npi": {
        "queue": "arq:NPI",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.npi",
        "target_function": "process_data",
        "run_shutdown": True,
        "job_prefix": "npi_start",
    },
    "nucc": {
        "job_prefix": "nucc_start",
        "queue": "arq:NUCC",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.nucc",
        "target_function": "process_data",
        "run_shutdown": True,
    },
    "code-sets": {
        "job_prefix": "code_sets_start",
        "queue": "arq:CodeSets",
        "function": "control_single_job_start",
        "payload": "control_wrapped_kwargs",
        "target_module": "process.code_sets",
        "target_function": "main",
    },
    "ms-drg": {
        "queue": "arq:MSDRG",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.ms_drg",
        "target_function": "managed_main",
    },
    "clinical-reference": {
        "queue": "arq:ClinicalReference",
        "function": "control_single_job_start",
        "payload": "control_wrapped_kwargs",
        "target_module": "process.clinical_reference",
        "target_function": "main",
    },
    "terminology-synonyms": {
        "queue": "arq:TerminologySynonyms",
        "function": "control_single_job_start",
        "payload": "control_wrapped_kwargs",
        "target_module": "process.terminology_synonyms",
        "target_function": "main",
    },
    "geo": {
        "queue": "arq:Geo",
        "function": "control_single_job_start",
        "payload": "control_wrapped_kwargs",
        "target_module": "process.geo_import",
        "target_function": "main",
    },
    "geo-census": {
        "queue": "arq:GeoCensus",
        "function": "control_single_job_start",
        "payload": "control_wrapped_kwargs",
        "target_module": "process.geo_census_import",
        "target_function": "load_geo_census_lookup",
    },
    "plan-attributes": {
        "queue": "arq:Attributes",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.attributes",
        "target_function": "plan_attributes_control_start",
    },
    "mrf-source-discovery": {
        "queue": "arq:MRFSourceDiscovery",
        "function": "control_single_job_start",
        "payload": "control_wrapped_kwargs",
        "target_module": "process.mrf_source_discovery",
        "target_function": "main",
    },
    "claims-pricing": {
        "queue": "arq:ClaimsPricing",
        "function": "claims_pricing_start",
        "payload": "run_import",
        "job_prefix": "claims_start",
    },
    "claims-procedures": {
        "queue": "arq:ClaimsPricing",
        "function": "claims_pricing_start",
        "payload": "run_import",
        "job_prefix": "claims_procedures_start",
    },
    "drug-claims": {
        "queue": "arq:DrugClaims",
        "function": "drug_claims_start",
        "payload": "run_import",
        "job_prefix": "drug_claims_start",
    },
    "provider-quality": {
        "queue": "arq:ProviderQuality",
        "function": "provider_quality_start",
        "payload": "run_import",
        "job_prefix": "provider_quality_start",
    },
    "partd-formulary-network": {
        "queue": "arq:PartDFormularyNetwork",
        "function": "partd_formulary_network_start",
        "payload": "run_import",
    },
    "pharmacy-license": {"queue": "arq:PharmacyLicense", "function": "pharmacy_license_start", "payload": "run_import"},
    "places-zcta": {
        "queue": "arq:PlacesZcta",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.places_zcta",
        "target_function": "process_data",
        "run_shutdown": True,
        "job_prefix": "places_zcta_start",
    },
    "lodes": {
        "queue": "arq:LODES",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.lodes",
        "target_function": "process_data",
        "run_shutdown": True,
    },
    "medicare-enrollment": {
        "queue": "arq:MedicareEnrollment",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.medicare_enrollment",
        "target_function": "process_data",
        "run_shutdown": True,
    },
    "cms-doctors": {
        "queue": "arq:CMSDoctors",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.cms_doctors",
        "target_function": "process_data",
        "run_shutdown": True,
    },
    "cms-npd": CMS_NPD_CONTROL_ADAPTER,
    "facility-anchors": {
        "queue": "arq:FacilityAnchors",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.facility_anchors",
        "target_function": "process_data",
        "run_shutdown": True,
    },
    "cms-star-ratings": CMS_STAR_RATINGS_CONTROL_ADAPTER,
    "pharmacy-economics": {
        "queue": "arq:PharmacyEconomics",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.pharmacy_economics",
        "target_function": "process_data",
        "run_shutdown": True,
    },
    "provider-enrichment": {
        "queue": "arq:ProviderEnrichment",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.provider_enrichment",
        "target_function": "process_data",
        "run_shutdown": True,
    },
    "provider-directory-fhir": {
        "queue": "arq:ProviderDirectoryFHIR",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.provider_directory_fhir",
        "target_function": "process_data",
        "run_shutdown": True,
        "job_prefix": "provider_directory_start",
    },
    **STATE_PROFILE_JOB_ADAPTERS,
    "entity-address-unified": {
        "queue": "arq:EntityAddressUnified",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.entity_address_unified",
        "target_function": "process_data",
        "run_shutdown": True,
    },
    "address-archive-v2-migrate": {
        "queue": "arq:AddressArchive",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.address_archive_migration",
        "target_function": "process_data",
    },
    "address-formatted-address": {
        "queue": "arq:AddressArchive",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.address_formatted_address",
        "target_function": "process_address_formatted_address",
    },
    "address-numeric-grid-alias": {
        "queue": "arq:AddressArchive",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.address_numeric_grid_alias_worker",
        "target_function": "process_data",
    },
    "address-strict-source-backfill": {
        "queue": "arq:AddressArchive",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.address_numeric_grid_alias_worker",
        "target_function": "process_address_strict_source_backfill",
    },
    "address-numeric-grid-alias-revoke": {
        "queue": "arq:AddressArchive",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.address_numeric_grid_alias_worker",
        "target_function": "process_address_numeric_grid_alias_revoke",
    },
    "openaddresses": {
        "queue": "arq:OpenAddresses",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.openaddresses",
        "target_function": "process_data",
        "run_shutdown": True,
    },
    "hospital-prices": {
        "queue": "arq:HospitalPrices",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.hospital_prices",
        "target_function": "process_data",
        "job_prefix": "hospital_prices_start",
    },
}
for _importer_name, _adapter_spec in list(_SINGLE_JOB_ADAPTERS.items()):
    if not _adapter_spec.get("job_prefix"):
        _SINGLE_JOB_ADAPTERS[_importer_name] = {
            **_adapter_spec,
            "job_prefix": f"{_importer_name.replace('-', '_')}_start",
        }

_PTG_CONTROL_QUEUE_BY_RESOURCE_CLASS = {
    "legacy": "arq:PTG",
    "small": "arq:PTGSmall",
    "normal": "arq:PTGNormal",
    "large": "arq:PTGLarge",
    "huge": "arq:PTGHuge",
}
_PTG_CONTROL_QUEUES = frozenset(_PTG_CONTROL_QUEUE_BY_RESOURCE_CLASS.values())
_PTG_FULL_REBUILD_TOKEN_PARAM = "_full_rebuild_token"
_PTG_FULL_REBUILD_SCOPE_PARAM = "_full_rebuild_scope_digest"
_PTG_FULL_REBUILD_MARKER_PARAM = "full_rebuild_requested"
_PTG_EXACT_WAVE_INTERNAL_PARAMS = frozenset(
    {
        "_wave_id",
        "_wave_digest",
        "_wave_job_id",
    }
)
_PTG_FULL_REBUILD_SCOPE_DIGEST_DOMAIN = b"PTG2V3FULLREBUILDSCOPE\x01"
_EPHEMERAL_PARAM_NAMES_BY_IMPORTER = {
    "ptg": frozenset(
        {
            _PTG_FULL_REBUILD_TOKEN_PARAM,
            _PTG_FULL_REBUILD_SCOPE_PARAM,
        }
    ),
}
_PROVIDER_DIRECTORY_CURRENT_VERSION_CENSUS_STRATEGY = (
    ProviderDirectoryFHIRAcquisitionStrategy.CUTOFF_BOUNDED_CURRENT_VERSION_CENSUS.value
)
_PROVIDER_DIRECTORY_SERVER_ISSUED_SUBSET_STRATEGY = (
    ProviderDirectoryFHIRAcquisitionStrategy.SERVER_ISSUED_TRAVERSAL_SUBSET.value
)
_CONTROL_HIDDEN_PARAM_NAMES_BY_IMPORTER = {
    "provider-directory-fhir": frozenset(
        {
            "provider_directory_acquisition_strategy",
            "provider_directory_census_cutoff",
            "provider_directory_pagination_root_run_id",
            "restart_expired_current_census_slice",
            "retry_of_run_id",
        }
    ),
}

_CANCELABLE_IMPORTERS = {
    "registry-publication-worker",
    "registry-ptg-source-worker",
    "registry-aca-source-worker",
    "registry-cms-source-worker",
    "registry-source-check",
    "registry-fhir-catalog-sync",
    *STATE_PROFILE_CANCELABLE_IMPORTERS,
    "ptg",
    "ptg-candidate-audit",
    "npi",
    "nucc",
    "places-zcta",
    "cms-doctors",
    "mrf-source-discovery",
    "provider-directory-fhir",
    "address-archive-v2-migrate",
    "address-formatted-address",
    "address-numeric-grid-alias",
    "address-strict-source-backfill",
    "address-numeric-grid-alias-revoke",
    "clinical-reference",
    "ms-drg",
    "openaddresses",
    "hospital-prices",
}
_FINISH_IMPORTERS = {
    "mrf",
    "claims-pricing",
    "claims-procedures",
    "drug-claims",
    "provider-quality",
    "partd-formulary-network",
    "pharmacy-license",
}


def utc_now() -> dt.datetime:
    """Return a naive UTC timestamp for persisted control-plane records."""

    return dt.datetime.now(dt.UTC).replace(tzinfo=None)


def _option_type_name(option: click.Option) -> str:
    if isinstance(option.type, click.Choice):
        return "choice"
    name = getattr(option.type, "name", None)
    return str(name or option.type or "string")


def _param_schema(command: click.Command) -> list[dict[str, Any]]:
    parameter_schema_list: list[dict[str, Any]] = []
    for param in command.params:
        if not isinstance(param, click.Option):
            continue
        option_schema_by_name = {
            "name": param.name,
            "opts": list(param.opts),
            "required": bool(param.required),
            "multiple": bool(param.multiple),
            "is_flag": bool(param.is_flag),
            "type": _option_type_name(param),
            "default": _json_safe_default(param.default),
            "help": param.help,
        }
        if isinstance(param.type, click.Choice):
            option_schema_by_name["choices"] = list(param.type.choices)
        parameter_schema_list.append(option_schema_by_name)
    return parameter_schema_list


def _registry_source_parameters(importer):
    """Describe exact source notifications without exposing CLI-only controls."""
    return [
        {
            "name": name,
            "opts": [],
            "required": True,
            "multiple": False,
            "is_flag": False,
            "type": "text",
            "default": None,
            "help": "Exact immutable source notification identity.",
        }
        for name in (
            ("capture_id", "recipe_sha256", "notification_sha256")
            if importer == "registry-aca-source-worker"
            else ("capture_id", "approval_sha256", "hold_sha256")
            if importer == "registry-ptg-source-worker"
            else ("source_schema", "receipt_id", "notification_sha256")
        )
    ]


def _control_param_schema(
    importer: str,
    command: click.Command,
) -> list[dict[str, Any]]:
    """Hide CLI-only controls from the authenticated import API catalog."""
    if importer == "registry-fhir-catalog-sync":
        return []

    if importer == "registry-publication-worker":
        return []
    if importer == "registry-source-check":
        return [
            {
                "name": name,
                "opts": [],
                "required": True,
                "multiple": False,
                "is_flag": False,
                "type": "integer" if name == "reporting_year" else "text",
                "default": None,
                "help": "Operator-allowlisted logical source scope.",
            }
            for name in ("source_system", "source_id", "edition_policy", "reporting_year")
        ]
    if importer in {"registry-cms-source-worker", "registry-ptg-source-worker", "registry-aca-source-worker"}:
        return _registry_source_parameters(importer)

    hidden_names = _CONTROL_HIDDEN_PARAM_NAMES_BY_IMPORTER.get(
        importer,
        frozenset(),
    )
    return [parameter for parameter in _param_schema(command) if parameter["name"] not in hidden_names]


def _json_safe_default(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, (list, tuple)):
        return [_json_safe_default(item) for item in value]
    if isinstance(value, dict):
        return {str(key): _json_safe_default(item) for key, item in value.items()}
    return None


_PLAN_PRICING_PREWARM_PARAM_NAMES = frozenset({"plan_release_id", "serving_revision_id", "projection_id"})


def _validate_plan_pricing_prewarm_params(
    importer: str,
    params_by_name: dict[str, Any],
) -> None:
    if importer != "plan-pricing-prewarm":
        return
    if set(params_by_name) != _PLAN_PRICING_PREWARM_PARAM_NAMES:
        raise ValueError(
            "plan-pricing-prewarm params must be exactly plan_release_id, serving_revision_id, and projection_id"
        )
    if any(
        type(params_by_name[name]) is not str
        or not params_by_name[name]
        or params_by_name[name] != params_by_name[name].strip()
        for name in _PLAN_PRICING_PREWARM_PARAM_NAMES
    ):
        raise ValueError("plan-pricing-prewarm params must be non-empty strings")


def _validate_plan_pricing_em_distance_params(
    importer: str,
    params_by_name: dict[str, Any],
) -> None:
    if importer != "plan-pricing-em-distance":
        return
    required_names = {"plan_release_id", "serving_revision_id"}
    if set(params_by_name) != required_names:
        raise ValueError("plan-pricing-em-distance params must be exactly plan_release_id and serving_revision_id")
    if any(
        type(params_by_name[name]) is not str
        or not params_by_name[name]
        or params_by_name[name] != params_by_name[name].strip()
        for name in required_names
    ):
        raise ValueError("plan-pricing-em-distance params must be non-empty strings")


def _plan_pricing_prewarm_registry_entry() -> dict[str, Any]:
    parameter_help_by_name = {
        "plan_release_id": "Exact current immutable plan release ID.",
        "serving_revision_id": "Exact current serving revision ID.",
        "projection_id": "Exact ready pricing projection ID.",
    }
    return {
        "name": "plan-pricing-prewarm",
        "engine": ENGINE_NAME,
        "family": "mrf",
        "kind": "control",
        "lifecycle": "single",
        "schedulable": False,
        "cancelable": False,
        "retryable": True,
        "enqueue_adapter": "arq_single_job",
        "queue": "arq:PTGCandidateAudit",
        "depends_on": [],
        "params_schema": [
            {
                "name": name,
                "opts": ["--" + name.replace("_", "-")],
                "required": True,
                "multiple": False,
                "is_flag": False,
                "type": "string",
                "default": None,
                "help": parameter_help_by_name[name],
            }
            for name in (
                "plan_release_id",
                "serving_revision_id",
                "projection_id",
            )
        ],
    }


def _plan_pricing_em_distance_registry_entry() -> dict[str, Any]:
    return {
        "name": "plan-pricing-em-distance",
        "engine": ENGINE_NAME,
        "family": "mrf",
        "kind": "control",
        "lifecycle": "single",
        "schedulable": False,
        "cancelable": False,
        "retryable": True,
        "enqueue_adapter": "arq_single_job",
        "queue": "arq:PTGCandidateAudit",
        "depends_on": [],
        "params_schema": [
            {
                "name": name,
                "opts": ["--" + name.replace("_", "-")],
                "required": True,
                "multiple": False,
                "is_flag": False,
                "type": "string",
                "default": None,
                "help": help_text,
            }
            for name, help_text in (
                ("plan_release_id", "Exact current immutable plan release ID."),
                ("serving_revision_id", "Exact current serving revision ID."),
            )
        ],
    }


def _membership_projection_registry_entry() -> dict[str, Any]:
    entry = _plan_pricing_em_distance_registry_entry()
    entry["name"] = "ptg-provider-membership-projection"
    entry["params_schema"] = [
        {
            "name": name,
            "opts": ["--" + name.replace("_", "-")],
            "required": True,
            "multiple": False,
            "is_flag": False,
            "type": "string",
            "default": None,
            "help": help_text,
        }
        for name, help_text in (
            ("source_key", "Exact audited physical source key."),
            ("snapshot_id", "Exact audited serving import snapshot."),
            ("code_system", "Canonical procedure code system."),
            ("code", "One canonical procedure code, with complete physical-key coverage."),
        )
    ]
    return entry


def _code_pricing_registry_entry() -> dict[str, Any]:
    from api.control_plan_pricing_code import code_pricing_registry_entry

    return code_pricing_registry_entry(_membership_projection_registry_entry())


def importer_registry() -> list[dict[str, Any]]:
    """Describe the importer commands exposed by the public control API."""

    from process import process_group, process_group_end

    finish_commands = set(process_group_end.commands)
    importers: list[dict[str, Any]] = []
    for name, command in sorted(process_group.commands.items()):
        importers.append(
            {
                "name": name,
                "engine": ENGINE_NAME,
                "family": _importer_family(name),
                "kind": "discovered" if name == "ptg" else "scheduled",
                "lifecycle": "start_finish" if name in finish_commands else "single",
                "schedulable": name in _SINGLE_JOB_ADAPTERS,
                "cancelable": name in _CANCELABLE_IMPORTERS,
                "retryable": True,
                "enqueue_adapter": "arq_single_job" if name in _SINGLE_JOB_ADAPTERS else "pending",
                "queue": _SINGLE_JOB_ADAPTERS.get(name, {}).get("queue"),
                "params_schema": _control_param_schema(name, command),
                **(
                    {"function": _SINGLE_JOB_ADAPTERS[name]["function"]}
                    if name
                    in {
                        "registry-publication-worker",
                        "registry-cms-source-worker",
                        "registry-ptg-source-worker",
                        "registry-aca-source-worker",
                        "registry-source-check",
                        "registry-fhir-catalog-sync",
                    }
                    else {}
                ),
                **({"profile_source": dict(_PROFILE_SOURCES[name])} if name in _PROFILE_SOURCES else {}),
            }
        )
    importers.extend(
        (
            projection_registry_entry(ENGINE_NAME),
            _plan_pricing_prewarm_registry_entry(),
            _plan_pricing_em_distance_registry_entry(),
            _membership_projection_registry_entry(),
            _code_pricing_registry_entry(),
            em_attribution_registry_entry(ENGINE_NAME),
        )
    )
    for importer in importers:
        # Dependencies belong to scheduler policy, not engine capability discovery.
        importer["depends_on"] = []
        importer["dependency_authority"] = "scheduler"
    return sorted(importers, key=lambda importer: importer["name"])


def importer_names() -> set[str]:
    """Return every importer name accepted by the control API."""

    return {entry["name"] for entry in importer_registry()}


def _importer_family(importer: str) -> str:
    if importer in {
        "ptg",
        "ptg-candidate-audit",
        "plan-pricing-projection",
        "plan-pricing-prewarm",
        "plan-pricing-em-distance",
        "ptg-provider-membership-projection",
        "plan-pricing-code-projection",
        EM_ATTRIBUTION_IMPORTER,
        "mrf",
        "mrf-source-discovery",
        "hospital-prices",
    }:
        return "mrf"
    if importer in {"claims-pricing", "claims-procedures", "drug-claims"}:
        return "claims"
    if importer in {
        "npi",
        "nucc",
        "provider-quality",
        "provider-enrichment",
        "provider-directory-fhir",
        *STATE_PROFILE_PROVIDER_IMPORTERS,
        "entity-address-unified",
        "cms-doctors",
        "cms-npd",
        "address-archive-v2-migrate",
        "address-formatted-address",
        "address-numeric-grid-alias",
        "address-strict-source-backfill",
        "address-numeric-grid-alias-revoke",
    }:
        return "provider"
    if importer in {"partd-formulary-network", "pharmacy-license", "pharmacy-economics"}:
        return "pharmacy"
    if importer in {"geo", "geo-census", "places-zcta", "lodes", "openaddresses"}:
        return "geo"
    if importer in {"code-sets", "ms-drg", "clinical-reference", "terminology-synonyms", "plan-attributes"}:
        return "reference"
    return "other"


def _new_run_id() -> str:
    return f"run_{uuid.uuid4().hex}"


async def node_health() -> dict[str, Any]:
    """Collect bounded database, Redis, worker, disk, and memory health."""

    artifact_root = Path(os.getenv("HLTHPRT_PTG2_ARTIFACT_ROOT") or os.getenv("HLTHPRT_PTG2_ARTIFACT_DIR") or "/tmp")
    health_checks_by_name: dict[str, dict[str, Any]] = {
        "database": await _database_check(),
        "redis": _redis_check(),
    }
    worker_checks_by_name, worker_status_by_queue, queue_depth_by_name = _worker_and_queue_health()
    health_checks_by_name.update(worker_checks_by_name)
    failing_checks = sorted(name for name, health_check in health_checks_by_name.items() if not health_check.get("ok"))
    return {
        "engine": ENGINE_NAME,
        "node_id": os.getenv("HLTHPRT_IMPORT_NODE_ID"),
        "status": "degraded" if failing_checks else "ok",
        "checks": health_checks_by_name,
        "mrf_acquisition_dataset": health_checks_by_name["database"].get("mrf_acquisition_dataset"),
        "mrf_acquisition_dataset_v2": health_checks_by_name["database"].get("mrf_acquisition_dataset_v2"),
        "failing_checks": failing_checks,
        "time": dt.datetime.now(dt.UTC).isoformat(),
        "features": {
            "control_api": True,
            "ptg_parse_preview": True,
            "enqueue_adapters": True,
            "enqueue_adapter_count": len(_SINGLE_JOB_ADAPTERS),
        },
        "ram": _ram_status(),
        "disk": _disk_status_by_name(artifact_root),
        "queue_depth": queue_depth_by_name,
        "workers": worker_status_by_queue,
    }


def _disk_status_by_name(artifact_root: Path) -> dict[str, Any]:
    """Return bounded artifact-volume usage without failing node health."""

    try:
        usage = shutil.disk_usage(artifact_root)
        return {
            "path": str(artifact_root),
            "total": usage.total,
            "used": usage.used,
            "free": usage.free,
        }
    except OSError:
        return {
            "path": str(artifact_root),
            "total": None,
            "used": None,
            "free": None,
        }


def _worker_and_queue_health() -> tuple[
    dict[str, dict[str, Any]],
    dict[str, Any],
    dict[str, int],
]:
    """Return worker and queue snapshots with independent failure states."""

    health_checks_by_name: dict[str, dict[str, Any]] = {}
    worker_status_by_queue: dict[str, Any] = {}
    try:
        worker_status_by_queue = _worker_health()
        health_checks_by_name["workers"] = {
            "ok": True,
            "running": sum(1 for worker_status in worker_status_by_queue.values() if worker_status.get("running")),
        }
    except Exception as exc:
        health_checks_by_name["workers"] = {"ok": False, "error": str(exc)}
    queue_depth_by_name: dict[str, int] = {}
    try:
        queue_depth_by_name = _queue_depths()
        health_checks_by_name["queue_depth"] = {"ok": True}
    except Exception as exc:
        health_checks_by_name["queue_depth"] = {"ok": False, "error": str(exc)}
    return health_checks_by_name, worker_status_by_queue, queue_depth_by_name


def _ram_status() -> dict[str, int | None]:
    total = available = None
    memory_values_by_name: dict[str, int] = {}

    try:
        with open("/proc/meminfo", "r", encoding="utf-8") as handle:
            for line in handle:
                key, _sep, raw_value = line.partition(":")
                parts = raw_value.strip().split()
                if parts and parts[0].isdigit():
                    memory_values_by_name[key] = int(parts[0]) * 1024
            total = memory_values_by_name.get("MemTotal")
            available = memory_values_by_name.get("MemAvailable")
    except OSError:
        memory_values_by_name.clear()
    if total is None and hasattr(os, "sysconf"):
        try:
            total = int(os.sysconf("SC_PAGE_SIZE")) * int(os.sysconf("SC_PHYS_PAGES"))
        except OSError, ValueError, TypeError:
            total = None
    return {
        "total": total,
        "available": available,
        "schedulable": (None if total is None else max(total - memory_values_by_name.get("Hugetlb", 0), 0)),
    }


async def _database_check() -> dict[str, Any]:
    return await mrf_acquisition.database_health(db)


def _redis_check() -> dict[str, Any]:
    try:
        _redis_client().ping()
        return {"ok": True}
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


def _worker_health() -> dict[str, Any]:
    from api.control_workers import worker_registry

    return {
        item["queue"]: {
            "worker_class": item["worker_class"],
            "role": item["role"],
            "running": item["running"],
            "pid": item.get("pid"),
        }
        for item in worker_registry()
    }


def _queue_depths() -> dict[str, int]:
    from api.control_queue_depth import live_queue_depth

    queues = {str(spec.get("queue")) for spec in _SINGLE_JOB_ADAPTERS.values() if str(spec.get("queue") or "").strip()}
    queues.update(_PTG_CONTROL_QUEUES)
    for importer in _FINISH_IMPORTERS:
        queue = str(_SINGLE_JOB_ADAPTERS.get(importer, {}).get("queue") or "").strip()
        if queue:
            queues.add(f"{queue}_finish")
    client = _redis_client()
    return {queue: live_queue_depth(client, queue) for queue in sorted(queues)}


def _redis_client() -> redis.Redis:
    dsn = os.getenv("HLTHPRT_REDIS_ADDRESS")
    if dsn:
        return redis.Redis.from_url(dsn, socket_connect_timeout=1.0, socket_timeout=1.0)
    settings = build_redis_settings()
    return redis.Redis(
        host=settings.host,
        port=settings.port,
        password=settings.password,
        db=settings.database,
        ssl=settings.ssl,
        socket_connect_timeout=1.0,
        socket_timeout=1.0,
    )


async def ensure_import_run_table() -> None:
    """Create the public import-run control table once per process."""

    if _IMPORT_RUN_ENSURE_STATE.ensured:
        return
    async with _IMPORT_RUN_ENSURE_LOCK:
        if _IMPORT_RUN_ENSURE_STATE.ensured:
            return
        await _ensure_import_run_table_once()
        _IMPORT_RUN_ENSURE_STATE.ensured = True


async def _ensure_import_run_table_once() -> None:
    if not hasattr(db, "connect") or not hasattr(db, "engine"):
        return
    await db.connect()
    if db.engine is None:
        return
    async with db.engine.begin() as conn:
        schema = ImportRun.__table__.schema or (os.getenv("HLTHPRT_DB_SCHEMA") or "mrf")
        quoted_schema = _quote_ident(schema)
        await conn.execute(text("SELECT pg_advisory_xact_lock(:lock_key)"), {"lock_key": _IMPORT_RUN_ADVISORY_LOCK_KEY})
        await conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {quoted_schema}"))
        relation_name = f"{schema}.{ImportRun.__tablename__}"
        table_exists = bool(
            (
                await conn.execute(
                    text("SELECT to_regclass(:relation_name) IS NOT NULL"),
                    {"relation_name": relation_name},
                )
            ).scalar()
        )
        await conn.run_sync(ImportRun.__table__.create, checkfirst=True)
        if table_exists:
            return
        for spec in getattr(ImportRun, "__my_additional_indexes__", []) or []:
            name = str(spec.get("name") or "").strip()
            columns = ", ".join(
                str(index_element).strip()
                for index_element in spec.get("index_elements", ())
                if str(index_element).strip()
            )
            if not name or not columns:
                continue
            unique = "UNIQUE " if spec.get("unique") else ""
            where = f" WHERE {spec['where']}" if spec.get("where") else ""
            await conn.execute(
                text(
                    f"CREATE {unique}INDEX IF NOT EXISTS {_quote_ident(name)} "
                    f"ON {quoted_schema}.{_quote_ident(ImportRun.__tablename__)} ({columns}){where}"
                )
            )


def _quote_ident(value: str) -> str:
    return '"' + str(value).replace('"', '""') + '"'


def parse_ptg_toc_preview(preview_payload_map: dict[str, Any]) -> dict[str, Any]:
    """Parse and summarize an inline PTG table of contents."""

    from process.ptg_parts.source_jobs import parse_toc_catalog_entries

    toc_content = preview_payload_map.get("toc")
    if not isinstance(toc_content, dict):
        raise ValueError("toc must be an object")
    toc_url = str(preview_payload_map.get("toc_url") or "inline://toc")
    entries = parse_toc_catalog_entries(
        toc_content,
        toc_url=toc_url,
        plan_ids=_string_list(preview_payload_map.get("plan_ids")),
        plan_name_contains=_string_list(preview_payload_map.get("plan_name_contains")),
        plan_market_types=_string_list(preview_payload_map.get("plan_market_types")),
    )
    catalog_entry_list = [asdict(entry) for entry in entries]
    by_domain: dict[str, int] = {}
    plan_by_identity: dict[tuple[str, ...], dict[str, Any]] = {}
    for catalog_entry in catalog_entry_list:
        domain = str(catalog_entry.get("domain") or "unknown")
        by_domain[domain] = by_domain.get(domain, 0) + 1
        for plan_details_by_field in catalog_entry.get("plan_info") or ():
            if not isinstance(plan_details_by_field, dict):
                continue
            plan_id = str(plan_details_by_field.get("plan_id") or "").strip()
            market_type = plan_details_by_field.get("plan_market_type")
            engine_plan_hash = str(plan_details_by_field.get("engine_plan_hash") or "").strip()
            if plan_id:
                plan_identity = (
                    ("engine_plan_hash", engine_plan_hash)
                    if engine_plan_hash
                    else ("legacy", plan_id, str(market_type or ""))
                )
                plan_by_identity[plan_identity] = plan_details_by_field
    return {
        "status": "parsed",
        "counts": {
            "entries": len(catalog_entry_list),
            "plans": len(plan_by_identity),
            "by_domain": by_domain,
        },
        "items": catalog_entry_list,
    }


def _string_list(value: Any) -> list[str] | None:
    if value is None:
        return None
    if isinstance(value, str):
        text = value.strip()
        return [text] if text else None
    if isinstance(value, (list, tuple)):
        normalized_text_list = [str(item).strip() for item in value if str(item).strip()]
        return normalized_text_list or None
    return None


_RUN_TIMESTAMP_KEYS = ("created_at", "started_at", "finished_at", "heartbeat_at")


def _serialize_run_timestamps(data: dict[str, Any]) -> dict[str, Any]:
    """Serialize naive-UTC run timestamps as timezone-aware UTC ISO-8601 strings."""
    data = dict(data)
    for key in _RUN_TIMESTAMP_KEYS:
        if data.get(key) is not None:
            data[key] = isoformat_utc(data[key])
    return data


def normalize_run(import_run: Any) -> dict[str, Any]:
    """Convert an import-run model or mapping to its API representation."""

    if import_run is None:
        return {}
    if hasattr(import_run, "to_json_dict"):
        run_by_field = import_run.to_json_dict()
    elif isinstance(import_run, dict):
        run_by_field = dict(import_run)
    else:
        run_by_field = {
            field_name: getattr(import_run, field_name)
            for field_name in ImportRun.__table__.columns.keys()
            if hasattr(import_run, field_name)
        }
    has_private_frozen_evidence = has_frozen_private_evidence(run_by_field)
    private_frozen_values: frozenset[str] = frozenset()
    if isinstance(run_by_field.get("params"), dict):
        if str(run_by_field.get("importer") or "") == "ptg" and has_private_frozen_evidence:
            private_frozen_values = frozen_private_scalar_values(run_by_field["params"])
        run_by_field["params"] = _params_for_import_run_response(
            str(run_by_field.get("importer") or ""),
            run_by_field["params"],
        )
    normalized_data = _overlay_live_progress(_serialize_run_timestamps(run_by_field))
    return failed_worker_arq.scrub_public_run(
        redact_frozen_public_values(
            normalized_data,
            private_frozen_values,
            strip_evidence=has_private_frozen_evidence,
        )
    )


def _params_for_import_run_storage(importer: str, params_by_name: dict[str, Any]) -> dict[str, Any]:
    """Remove importer-specific ephemeral values from persisted API state."""

    ephemeral_param_names = _EPHEMERAL_PARAM_NAMES_BY_IMPORTER.get(importer, frozenset())
    return {name: param_value for name, param_value in params_by_name.items() if name not in ephemeral_param_names}


def _params_for_import_run_response(
    importer: str,
    params_by_name: dict[str, Any],
) -> dict[str, Any]:
    """Project private multipart coordinates to an opaque public run marker."""

    stored_params_by_name = _params_for_import_run_storage(importer, params_by_name)
    stored_params_by_name.pop(COLLECTION_PROOF_PARAM, None)
    if importer != "ptg":
        return stored_params_by_name
    stored_params_by_name.pop(INVALID_PRICE_EXCLUSION_POLICY_FIELD, None)
    if protected_singleton_direct_presence(stored_params_by_name):
        public_params_by_name = {
            name: param_value
            for name, param_value in stored_params_by_name.items()
            if name not in DIRECT_RATE_FILE_PROTECTED_FIELDS and name not in {"source_file_id", "source_key"}
        }
        public_params_by_name[DIRECT_RATE_FILE_PUBLIC_MARKER] = True
        public_params_by_name[DIRECT_RATE_FILE_INTENT_SHA256_FIELD] = stored_params_by_name[
            DIRECT_RATE_FILE_INTENT_SHA256_FIELD
        ]
        public_params_by_name["max_files"] = 1
        return public_params_by_name
    if not protected_frozen_tuple_presence(stored_params_by_name):
        return stored_params_by_name
    public_params_by_name = {
        name: param_value
        for name, param_value in stored_params_by_name.items()
        if name not in FROZEN_RATE_FILE_PROTECTED_FIELDS
    }
    public_params_by_name["frozen_rate_file_set_protected"] = True
    public_params_by_name["frozen_rate_file_count"] = int(stored_params_by_name["frozen_rate_file_count"])
    return public_params_by_name


@dataclass(frozen=True)
class _ImportParamViews:
    persisted_by_name: dict[str, Any]
    enqueue_by_name: dict[str, Any]


def _import_param_views(
    importer: str,
    params_by_name: dict[str, Any],
    *,
    run_id: str,
) -> _ImportParamViews:
    """Build separate persisted and one-shot enqueue parameter mappings."""

    collection_proof = validated_collection_dispatch(importer, params_by_name)
    if collection_proof is not None:
        params_by_name = {**params_by_name, COLLECTION_PROOF_PARAM: collection_proof}
    if importer != "ptg":
        return _ImportParamViews(persisted_by_name=dict(params_by_name), enqueue_by_name=dict(params_by_name))
    if _PTG_FULL_REBUILD_SCOPE_PARAM in params_by_name:
        raise ValueError("PTG full rebuild scope is internal and cannot be supplied")
    if _PTG_FULL_REBUILD_MARKER_PARAM in params_by_name:
        raise ValueError("PTG full rebuild marker is internal and cannot be supplied")
    if _PTG_EXACT_WAVE_INTERNAL_PARAMS.intersection(params_by_name):
        raise ValueError("PTG exact-wave identity is internal and cannot be supplied")
    ordinary_params_by_name = {
        name: param_value for name, param_value in params_by_name.items() if name != _PTG_FULL_REBUILD_TOKEN_PARAM
    }
    if _PTG_FULL_REBUILD_TOKEN_PARAM not in params_by_name:
        return _ImportParamViews(
            persisted_by_name=ordinary_params_by_name,
            enqueue_by_name=dict(ordinary_params_by_name),
        )
    scope_digest = _ptg_full_rebuild_scope_digest(
        params_by_name[_PTG_FULL_REBUILD_TOKEN_PARAM],
        run_id=run_id,
    )
    return _ImportParamViews(
        persisted_by_name={
            **ordinary_params_by_name,
            _PTG_FULL_REBUILD_MARKER_PARAM: True,
        },
        enqueue_by_name={
            **ordinary_params_by_name,
            _PTG_FULL_REBUILD_SCOPE_PARAM: scope_digest,
        },
    )


def _assert_ptg_rebuild_request_params(
    importer: str,
    params_by_name: dict[str, Any],
) -> None:
    """Reject internal rebuild fields at the authenticated request boundary."""

    if importer != "ptg":
        return
    if _PTG_FULL_REBUILD_SCOPE_PARAM in params_by_name:
        raise ValueError("PTG full rebuild scope is internal and cannot be supplied")
    if _PTG_FULL_REBUILD_MARKER_PARAM in params_by_name:
        raise ValueError("PTG full rebuild marker is internal and cannot be supplied")
    if _PTG_EXACT_WAVE_INTERNAL_PARAMS.intersection(params_by_name):
        raise ValueError("PTG exact-wave identity is internal and cannot be supplied")


def _ptg_full_rebuild_scope_digest(raw_token: Any, *, run_id: str) -> str:
    """Derive a domain-separated scope from one canonical token and run id."""

    if not isinstance(raw_token, str):
        raise ValueError("private PTG full rebuild token must be a valid UUID")
    try:
        normalized_token = uuid.UUID(raw_token)
    except (AttributeError, ValueError) as exc:
        raise ValueError("private PTG full rebuild token must be a valid UUID") from exc
    if raw_token != str(normalized_token):
        raise ValueError("private PTG full rebuild token must be a valid UUID")
    if not run_id:
        raise ValueError("private PTG full rebuild request requires a control run id")
    run_id_bytes = run_id.encode("utf-8")
    return hashlib.sha256(
        _PTG_FULL_REBUILD_SCOPE_DIGEST_DOMAIN
        + normalized_token.bytes
        + len(run_id_bytes).to_bytes(4, byteorder="big")
        + run_id_bytes
    ).hexdigest()


def _overlay_live_progress(data: dict[str, Any]) -> dict[str, Any]:
    if data.get("status") not in ACTIVE_STATUSES or has_durable_factor_phase(data):
        return data
    live = read_live_progress(str(data.get("run_id") or ""))
    if not live:
        return data
    data = dict(data)
    data["progress"] = {**dict(data.get("progress") or {}), **progress_payload_from_live(live)}
    estimate = estimate_payload_from_live(live)
    if estimate:
        data["estimate"] = estimate
    phase = live.get("phase") or data.get("phase_detail")
    if phase:
        data["phase_detail"] = str(phase)[:128]
    return data


def _finish_params_for(
    importer: str,
    current: dict[str, Any],
    finish_payload_map: dict[str, Any],
) -> dict[str, Any]:
    current_params_by_name = dict(current.get("params") or {})
    overrides = finish_payload_map.get("params") if isinstance(finish_payload_map.get("params"), dict) else {}
    current_params_by_name.update(overrides)
    test_mode = bool(
        finish_payload_map.get(
            "test_mode",
            current_params_by_name.get(
                "test_mode",
                current_params_by_name.get("test", False),
            ),
        )
    )
    import_id = (
        finish_payload_map.get("import_id")
        or current_params_by_name.get("import_id")
        or current.get("import_id")
        or utc_now().strftime("%Y%m%d")
    )
    finish_params_by_name = {
        "import_id": str(import_id),
        "test_mode": test_mode,
    }
    if importer != "mrf":
        finish_params_by_name["run_id"] = current["run_id"]
    manifest_path = finish_payload_map.get("manifest_path") or current_params_by_name.get("manifest_path")
    if manifest_path:
        finish_params_by_name["manifest_path"] = manifest_path
    return finish_params_by_name


def _finish_function(importer: str):
    if importer in {"claims-pricing", "claims-procedures"}:
        from process.claims_pricing import finish_main

        return finish_main
    if importer == "drug-claims":
        from process.drug_claims import finish_main

        return finish_main
    if importer == "provider-quality":
        from process.provider_quality import finish_main

        return finish_main
    if importer == "partd-formulary-network":
        from process.partd_formulary_network import finish_main

        return finish_main
    if importer == "pharmacy-license":
        from process.pharmacy_license import finish_main

        return finish_main
    if importer == "mrf":
        from process.initial import finish_main

        return finish_main
    raise ValueError(f"importer does not support finalize: {importer}")


async def list_import_runs(
    *,
    status: str | None = None,
    importer: str | None = None,
    retry_of_run_id: str | None = None,
    limit: int = 50,
    cursor: str | None = None,
) -> list[dict[str, Any]]:
    """Return the items from one filtered import-run page."""

    page = await list_import_runs_page(
        status=status,
        importer=importer,
        retry_of_run_id=retry_of_run_id,
        limit=limit,
        cursor=cursor,
    )
    return page["items"]


async def list_import_runs_page(
    *,
    status: str | None = None,
    importer: str | None = None,
    retry_of_run_id: str | None = None,
    limit: int = 50,
    cursor: str | None = None,
) -> dict[str, Any]:
    """Return a stable cursor page of filtered import runs."""

    bounded_limit = max(1, min(int(limit or 50), MAX_IMPORT_RUN_LIST_LIMIT))
    statement = select(ImportRun)
    if status:
        statement = statement.where(ImportRun.status == status)
    if importer:
        statement = statement.where(ImportRun.importer == importer)
    if retry_of_run_id:
        statement = statement.where(ImportRun.retry_of_run_id == retry_of_run_id)
    if cursor:
        created_at, run_id = _decode_import_run_cursor(cursor)
        statement = statement.where(
            or_(
                ImportRun.created_at < created_at,
                and_(ImportRun.created_at == created_at, ImportRun.run_id < run_id),
            )
        )
    statement = statement.order_by(ImportRun.created_at.desc(), ImportRun.run_id.desc()).limit(bounded_limit + 1)
    query_result = await db.execute(statement)
    run_rows = list(query_result.scalars().all())
    next_cursor = None
    if len(run_rows) > bounded_limit:
        next_run_row = run_rows[bounded_limit - 1]
        next_cursor = _encode_import_run_cursor(next_run_row.created_at, next_run_row.run_id)
        run_rows = run_rows[:bounded_limit]
    return {
        "items": [normalize_run(run_row) for run_row in run_rows],
        "next_cursor": next_cursor,
    }


def _encode_import_run_cursor(created_at: dt.datetime | None, run_id: str) -> str | None:
    if created_at is None or not run_id:
        return None
    if created_at.tzinfo is not None:
        created_at = created_at.astimezone(dt.UTC).replace(tzinfo=None)
    payload = json.dumps({"created_at": created_at.isoformat(), "run_id": run_id}, separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(payload).decode().rstrip("=")


def _decode_import_run_cursor(cursor: str) -> tuple[dt.datetime, str]:
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        payload = json.loads(base64.urlsafe_b64decode(padded.encode()).decode())
        created_at = dt.datetime.fromisoformat(str(payload["created_at"]).replace("Z", "+00:00"))
        run_id = str(payload["run_id"]).strip()
    except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
        raise ValueError("invalid cursor") from exc
    if not run_id:
        raise ValueError("invalid cursor")
    if created_at.tzinfo is not None:
        created_at = created_at.astimezone(dt.UTC).replace(tzinfo=None)
    return created_at, run_id


async def _read_control_run(run_id):
    """Read one durable import-run row."""
    result = await db.execute(select(ImportRun).where(ImportRun.run_id == run_id).limit(1))
    return result.scalar_one_or_none()


async def get_import_run(run_id: str) -> dict[str, Any] | None:
    """Return one import run; plan-pricing terminalization stays explicit."""

    if not (durable_run := await _read_control_run(run_id)):
        return None
    raw_durable_progress = (
        durable_run.get("progress") if isinstance(durable_run, dict) else getattr(durable_run, "progress", None)
    )
    durable_progress_by_field = dict(raw_durable_progress) if isinstance(raw_durable_progress, dict) else {}
    failed_worker_arq.record_observed_pod_uid(run_id, durable_progress_by_field)
    public_run = normalize_run(durable_run)
    if (reconciled := await settle_pending_pricing_run(public_run)) is not None:
        return reconciled
    if public_run.get("importer") not in STALE_WORKER_RECONCILIATION_IMPORTERS and public_run.get("importer") != "nucc":
        sync_candidate_by_field = {**public_run, "progress": durable_progress_by_field}
        synced_run = await _sync_terminal_worker_failure(sync_candidate_by_field)
        if synced_run is not sync_candidate_by_field:
            public_run = synced_run
    blank_metrics_by_name = await _allowed_amount_blank_terminal_metrics(durable_run, public_run)
    if blank_metrics_by_name is not None:
        blank_metrics_by_name = {
            metric_name: metric_value
            for metric_name, metric_value in blank_metrics_by_name.items()
            if metric_name != "source_key"
        }
        public_run["metrics"] = {
            **dict(public_run.get("metrics") or {}),
            **blank_metrics_by_name,
        }
    return public_run


def _blank_projection_inputs(
    durable_run: Any,
    public_run: dict[str, Any],
) -> tuple[dict[str, Any], str, dict[str, Any]] | None:
    """Return protected coordinates only for the exact failed outer run."""

    # Public normalization removes the protected coordinates needed here.
    params = durable_run.params if isinstance(getattr(durable_run, "params", None), dict) else {}
    source_file_import_id = str(getattr(durable_run, "source_file_import_id", None) or "").strip()
    error = public_run.get("error")
    if (
        public_run.get("importer") != "ptg"
        or public_run.get("status") != "failed"
        or not isinstance(error, dict)
        or error.get("code") != "ptg_import_failed"
        or error.get("message") != ALLOWED_AMOUNT_BLANK_ERROR
        or not source_file_import_id
        or params.get("source_file_import_id") != source_file_import_id
        or params.get("import_id") != source_file_import_id
        or params.get("max_files") != 1
        or not params.get("allowed_url")
        or params.get("in_network_url") is not None
    ):
        return None
    return params, source_file_import_id, error


async def _allowed_amount_blank_terminal_metrics(
    durable_run: Any,
    public_run: dict[str, Any],
) -> dict[str, Any] | None:
    """Load the narrow durable proof for a failed singleton allowed file."""

    projection_inputs = _blank_projection_inputs(durable_run, public_run)
    if projection_inputs is None:
        return None
    params, source_file_import_id, error = projection_inputs
    engine_run_result = await db.execute(
        select(PTG2ImportRun).where(PTG2ImportRun.import_run_id == f"ptg2:{source_file_import_id}").limit(1)
    )
    engine_run = engine_run_result.scalar_one_or_none()
    report = engine_run.report if engine_run is not None and isinstance(engine_run.report, dict) else {}
    snapshot_id = report.get("snapshot_id")
    if not isinstance(snapshot_id, str) or not snapshot_id:
        return None
    snapshot_result = await db.execute(select(PTG2Snapshot).where(PTG2Snapshot.snapshot_id == snapshot_id).limit(1))
    return allowed_amount_blank_metrics(
        source_file_import_id=source_file_import_id,
        source_key=str(params.get("source_key") or ""),
        import_month=params.get("import_month"),
        plan_ids=params.get("plan_ids") or [],
        plan_market_types=params.get("plan_market_types") or [],
        outer_error=error,
        engine_run=engine_run,
        engine_snapshot=snapshot_result.scalar_one_or_none(),
    )


async def _sync_terminal_worker_failure(run: dict[str, Any]) -> dict[str, Any]:
    """Persist a failed worker only while its observed run still owns the attempt."""
    if run.get("status") == "failed":
        await failed_worker_arq.recover_failed_worker_arq_state(
            run,
            now_utc=utc_now(),
            is_cms_run=lambda candidate: cms_registry_stop.failure_attempt(candidate) is not None,
            fetch_worker_status=_active_worker_state,
            select_failed_entry=_failed_worker_state_item,
            cleanup_fn=_cleanup_failed_worker_arq_state,
        )
        return run
    if not failed_worker_arq.is_reconcilable_worker_run_status(run):
        return run
    try:
        cms_attempt = cms_registry_stop.failure_attempt(run)
    except ValueError, KeyError, TypeError:
        return run
    if _is_terminal_worker_failure_skipped(run):
        return run
    if str(run.get("importer") or "") == "ptg" and await is_ptg_wave_owned_run(db, str(run.get("run_id") or "")):
        return run
    worker_status = await _active_worker_state(run)
    failed_item = _failed_worker_state_item(worker_status)
    if failed_item is None:
        return run
    if not await failed_worker_arq.is_failed_worker_attempt_owned(
        run,
        failed_item=failed_item,
        deps=_failed_worker_arq_deps(),
    ):
        return run
    return await _persist_terminal_worker_failure(run, worker_status, failed_item, cms_attempt)


def _is_terminal_worker_failure_skipped(run: dict[str, Any]) -> bool:
    return (
        run.get("importer") == "places-zcta"
        and run.get("status") == "finalizing"
        and isinstance(run.get("metrics"), dict)
        and run["metrics"].get("places_handoff") is not None
    )


async def _persist_terminal_worker_failure(
    run: dict[str, Any],
    worker_status: dict[str, Any],
    failed_item: dict[str, Any],
    cms_attempt: Any,
) -> dict[str, Any]:
    now = utc_now()
    raw_progress = run.get("progress")
    preserved_pod_uid = (
        str(raw_progress.get("worker_pod_uid") or "").strip() if isinstance(raw_progress, dict) else ""
    ) or None
    progress_dict = _worker_failure_progress(cms_attempt, worker_pod_uid=preserved_pod_uid)
    metrics_map = {
        **dict(run.get("metrics") or {}),
        "terminal_worker_state": failed_worker_arq.scrub_public_worker_status(worker_status),
    }
    error_dict = _worker_job_failure_error(failed_item)
    updated = await db.execute(
        _worker_failure_update_statement(run).values(
            status="failed",
            phase_detail="worker job failed",
            heartbeat_at=now,
            finished_at=now,
            progress=progress_dict,
            metrics=metrics_map,
            error=error_dict,
        )
    )
    if updated.rowcount != 1:
        latest = await _read_control_run(run["run_id"])
        failed_worker_arq.record_observed_run_pod_uid(run["run_id"], latest)
        return normalize_run(latest) if latest is not None else failed_worker_arq.scrub_public_run(run)
    terminal_run_by_field = {
        **run,
        "status": "failed",
        "phase_detail": "worker job failed",
        "heartbeat_at": isoformat_utc(now),
        "finished_at": isoformat_utc(now),
        "progress": progress_dict,
        "metrics": metrics_map,
        "error": error_dict,
    }
    await _cleanup_failed_worker_arq_state(
        terminal_run_by_field,
        worker_status=worker_status,
        failed_item=failed_item,
        has_cms_attempt=cms_attempt is not None,
    )
    return failed_worker_arq.scrub_public_run(terminal_run_by_field)


def _failed_worker_arq_deps() -> failed_worker_arq.FailedWorkerArqDeps:
    return failed_worker_arq.FailedWorkerArqDeps(
        resolve_identity=_arq_cleanup_identity,
        resolve_canonical_identity=_reconciliation_arq_identity,
        is_job_owned=_is_arq_job_owned_by_run,
        resolve_worker_proof=lambda candidate, job_id, timeout_seconds: failed_worker_arq.resolve_failed_worker_proof(
            candidate, job_id, timeout_seconds, build_worker_request=_active_worker_cancel_payload
        ),
        create_pool_fn=create_pool,
        build_redis_settings_fn=build_redis_settings,
        job_serializer=serialize_job,
        job_deserializer=deserialize_job,
    )


async def _cleanup_failed_worker_arq_state(
    terminal_run: dict[str, Any],
    *,
    worker_status: dict[str, Any],
    failed_item: dict[str, Any],
    has_cms_attempt: bool,
    timeout_seconds: float | None = None,
) -> dict[str, Any]:
    """Remove stale ARQ keys for one durably failed worker run."""
    timeout_kwargs = {"timeout_seconds": timeout_seconds} if timeout_seconds is not None else {}
    return await failed_worker_arq.cleanup_failed_worker_arq_state(
        terminal_run,
        worker_status=worker_status,
        failed_item=failed_item,
        has_cms_attempt=has_cms_attempt,
        deps=_failed_worker_arq_deps(),
        **timeout_kwargs,
    )


_worker_failure_progress = failed_worker_arq.worker_failure_progress
_worker_job_failure_error = failed_worker_arq.worker_job_failure_error


def _worker_failure_update_statement(run: dict[str, Any]):
    """Fence a stale worker report from replacing newer attempt ownership."""
    statement = _where_no_places_handoff(
        update(ImportRun).where(
            ImportRun.run_id == run["run_id"],
            ImportRun.importer == run["importer"],
            ImportRun.status == run["status"],
        )
    )
    raw_progress = run.get("progress")
    progress_by_field = raw_progress if isinstance(raw_progress, dict) else {}
    for key in ("attempt_id", "attempt_started_at", "worker_pod_uid"):
        expected_attempt_value = progress_by_field.get(key)
        if expected_attempt_value is not None:
            statement = statement.where(ImportRun.progress[key].as_string() == str(expected_attempt_value))
        else:
            statement = statement.where(ImportRun.progress[key].as_string().is_(None))
    return statement


async def _active_worker_state(run: dict[str, Any], *, timeout_seconds: float | None = None) -> dict[str, Any]:
    payload = _active_worker_cancel_payload(run)
    if not payload:
        return {"status": "unsupported", "items": []}
    try:
        from api.control_workers import worker_state

        if timeout_seconds is not None:
            return await asyncio.to_thread(worker_state, payload, timeout_seconds=timeout_seconds)
        return await asyncio.to_thread(worker_state, payload)
    except Exception as exc:
        return {"status": "error", "items": [], "message": str(exc)}


def _failed_worker_state_item(worker_status: dict[str, Any]) -> dict[str, Any] | None:
    items = worker_status.get("items") if isinstance(worker_status, dict) else None
    if not isinstance(items, list):
        return None
    for item in items:
        if isinstance(item, dict) and item.get("job_status") == "failed" and item.get("terminal_failed") is True:
            return item
    return None


def _required_reconciliation_timestamp(value: Any, field_name: str) -> dt.datetime:
    if type(value) is not str or not value or value != value.strip():
        raise ValueError(f"{field_name} must be a non-empty UTC timestamp")
    try:
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"{field_name} must be a valid UTC timestamp") from exc
    if parsed.tzinfo is None:
        raise ValueError(f"{field_name} must include a UTC offset")
    return parsed.astimezone(dt.UTC).replace(tzinfo=None)


def _validated_stale_worker_reconciliation(
    payload: dict[str, Any],
) -> dict[str, Any]:
    if type(payload) is not dict or set(payload) != _STALE_WORKER_RECONCILIATION_FIELDS:
        raise ValueError(
            "request must contain exactly expected_importer, expected_status, "
            "expected_heartbeat_at, expected_attempt_id, and "
            "expected_attempt_started_at"
        )
    importer = payload.get("expected_importer")
    if type(importer) is not str or importer not in STALE_WORKER_RECONCILIATION_IMPORTERS:
        raise ValueError("expected_importer does not support worker reconciliation")
    if payload.get("expected_status") != "running":
        raise ValueError("expected_status must be running")
    attempt_id = payload.get("expected_attempt_id")
    attempt_started_at = payload.get("expected_attempt_started_at")
    if type(attempt_id) is not str or not attempt_id or attempt_id != attempt_id.strip():
        raise ValueError("expected_attempt_id must be a non-empty string")
    _ = _required_reconciliation_timestamp(
        attempt_started_at,
        "expected_attempt_started_at",
    )
    return {
        **payload,
        "expected_heartbeat": _required_reconciliation_timestamp(
            payload.get("expected_heartbeat_at"),
            "expected_heartbeat_at",
        ),
    }


def _raw_connection_run(connection_row: Any) -> dict[str, Any]:
    mapping = getattr(connection_row, "_mapping", None)
    if mapping is not None:
        return dict(mapping)
    return dict(connection_row) if isinstance(connection_row, dict) else {}


async def _locked_reconciliation_run(
    connection: Any,
    run_id: str,
) -> dict[str, Any] | None:
    rows = await connection.all(
        select(ImportRun.__table__).where(ImportRun.run_id == run_id).limit(1).with_for_update()
    )
    return _raw_connection_run(rows[0]) if rows else None


def _reconciliation_attempt(run: dict[str, Any]) -> tuple[str, str]:
    progress = run.get("progress") if isinstance(run.get("progress"), dict) else {}
    attempt_pair = _cancel_attempt_pair(progress)
    if attempt_pair is None:
        raise StaleWorkerReconciliationConflict("run does not have a complete worker attempt identity")
    return attempt_pair


def _is_same_lifecycle_lost_result(
    run: dict[str, Any],
    expected: dict[str, Any],
) -> bool:
    error = run.get("error") if isinstance(run.get("error"), dict) else {}
    progress = run.get("progress") if isinstance(run.get("progress"), dict) else {}
    try:
        observed_heartbeat = _required_reconciliation_timestamp(
            error.get("observed_heartbeat_at"),
            "observed_heartbeat_at",
        )
    except ValueError:
        return False
    return (
        run.get("status") == "failed"
        and error.get("code") == "worker_lifecycle_lost"
        and run.get("importer") == expected["expected_importer"]
        and observed_heartbeat == expected["expected_heartbeat"]
        and error.get("attempt_id") == expected["expected_attempt_id"]
        and error.get("attempt_started_at") == expected["expected_attempt_started_at"]
        and progress.get("attempt_id") == expected["expected_attempt_id"]
        and progress.get("attempt_started_at") == expected["expected_attempt_started_at"]
    )


def _stale_worker_receipt(
    run: dict[str, Any],
    *,
    reconciled: bool,
) -> dict[str, Any]:
    progress = run.get("progress") if isinstance(run.get("progress"), dict) else {}
    error = run.get("error") if isinstance(run.get("error"), dict) else {}
    return {
        "run_id": run.get("run_id"),
        "importer": run.get("importer"),
        "status": run.get("status"),
        "reconciled": reconciled,
        "error_code": error.get("code"),
        "attempt_id": progress.get("attempt_id"),
        "attempt_started_at": progress.get("attempt_started_at"),
    }


def _arq_evidence_keys(job_id: str) -> tuple[tuple[str, str], ...]:
    return tuple((field, prefix + job_id) for field, prefix in _ARQ_EVIDENCE_KEY_PREFIXES)


async def _arq_worker_presence(run: dict[str, Any]) -> dict[str, Any]:
    _run_id, _importer, queue, job_id = _reconciliation_arq_identity(run)
    return await _arq_job_presence(queue, job_id)


async def _arq_job_presence(queue: str, job_id: str) -> dict[str, Any]:
    """Read one exact queue/job identity without changing queued work."""
    arq_keys_by_field = _arq_evidence_keys(job_id)
    redis_pool = await create_pool(
        build_redis_settings(),
        job_serializer=serialize_job,
        job_deserializer=deserialize_job,
    )
    try:
        async with redis_pool.pipeline(transaction=True) as pipe:
            pipe.zscore(queue, job_id)
            for _field, key in arq_keys_by_field:
                pipe.exists(key)
            queue_score, *presence_flags = await pipe.execute()
    finally:
        await redis_pool.aclose(close_connection_pool=True)
    return {
        "queue_member": queue_score is not None,
        **{
            field: bool(is_present)
            for (field, _key), is_present in zip(
                arq_keys_by_field,
                presence_flags,
                strict=True,
            )
        },
    }


def _require_stale_worker_identity(
    run: dict[str, Any],
    expected: dict[str, Any],
    now: dt.datetime,
) -> tuple[str, str, dt.datetime]:
    if run.get("importer") != expected["expected_importer"]:
        raise StaleWorkerReconciliationConflict("importer changed during reconciliation")
    if run.get("status") != expected["expected_status"]:
        raise StaleWorkerReconciliationConflict("run status changed during reconciliation")
    attempt_id, attempt_started_at = _reconciliation_attempt(run)
    if attempt_id != expected["expected_attempt_id"] or attempt_started_at != expected["expected_attempt_started_at"]:
        raise StaleWorkerReconciliationConflict("worker attempt changed during reconciliation")
    heartbeat_at = run.get("heartbeat_at")
    if not isinstance(heartbeat_at, dt.datetime):
        raise StaleWorkerReconciliationConflict("run heartbeat is unavailable")
    if heartbeat_at.tzinfo is not None:
        heartbeat_at = heartbeat_at.astimezone(dt.UTC).replace(tzinfo=None)
    if heartbeat_at != expected["expected_heartbeat"]:
        raise StaleWorkerReconciliationConflict("run heartbeat changed during reconciliation")
    if now - heartbeat_at < dt.timedelta(seconds=STALE_WORKER_RECONCILIATION_MIN_AGE_SECONDS):
        raise StaleWorkerReconciliationConflict("run heartbeat is not stale")
    return attempt_id, attempt_started_at, heartbeat_at


def _require_absent_worker_state(
    kubernetes_by_field: dict[str, Any],
    arq_by_field: dict[str, Any],
) -> None:
    if kubernetes_by_field.get("enabled") is not True:
        raise StaleWorkerReconciliationUnavailable("Kubernetes worker lookup is unavailable")
    if int(kubernetes_by_field.get("job_count") or 0) or int(kubernetes_by_field.get("pod_count") or 0):
        raise StaleWorkerReconciliationConflict("Kubernetes worker evidence is still present")
    if any(arq_by_field.get(key) for key in ("queue_member", "job", "retry", "in_progress", "result")):
        raise StaleWorkerReconciliationConflict("ARQ worker evidence is still present")


def _reconciliation_worker_payload(run: dict[str, Any]) -> dict[str, Any]:
    run_id, importer, queue, _job_id = _reconciliation_arq_identity(run)
    metrics = run.get("metrics") if isinstance(run.get("metrics"), dict) else {}
    persisted_queue = str(metrics.get("queue") or "").strip()
    if persisted_queue and persisted_queue != queue:
        raise StaleWorkerReconciliationConflict("persisted worker queue conflicts with importer adapter")
    payload = {
        "run_id": run_id,
        "importer": importer,
        "queue": queue,
        "worker_class": str(metrics.get("worker_class") or "").strip(),
    }
    return {key: value for key, value in payload.items() if value}


def _reconciliation_arq_identity(
    run: dict[str, Any],
) -> tuple[str, str, str, str]:
    run_id = str(run.get("run_id") or "").strip()
    importer = str(run.get("importer") or "").strip()
    metrics_by_name = run.get("metrics") if isinstance(run.get("metrics"), dict) else {}
    if importer == "ptg":
        queue = str(metrics_by_name.get("queue") or "").strip()
        resource_class = str(metrics_by_name.get("resource_class") or "").strip()
        expected_queue = _PTG_CONTROL_QUEUE_BY_RESOURCE_CLASS.get(resource_class)
        if not queue or expected_queue != queue:
            raise StaleWorkerReconciliationConflict("persisted PTG queue conflicts with resource class")
        adapter_by_name = {**_SINGLE_JOB_ADAPTERS["ptg"], "queue": queue}
    else:
        adapter_by_name = _adapter_for_import_row(run)
    if not run_id or not importer or adapter_by_name is None:
        raise StaleWorkerReconciliationConflict("exact ARQ identity is unavailable")
    queue = str(adapter_by_name["queue"])
    canonical_job_id = _enqueue_job_options(
        adapter_by_name,
        {"run_id": run_id},
    ).get("_job_id")
    if not canonical_job_id:
        raise StaleWorkerReconciliationConflict("exact ARQ job ID is unavailable")
    persisted_job_id = str(metrics_by_name.get("job_id") or "").strip()
    if (importer == "ptg" and not persisted_job_id) or (persisted_job_id and persisted_job_id != canonical_job_id):
        raise StaleWorkerReconciliationConflict("persisted ARQ job ID conflicts with importer adapter")
    return run_id, importer, queue, canonical_job_id


async def _verified_absent_worker(
    run_by_field: dict[str, Any],
    expected_by_field: dict[str, Any],
    now: dt.datetime,
) -> tuple[str, str, dt.datetime]:
    attempt_id, attempt_started_at, heartbeat_at = _require_stale_worker_identity(
        run_by_field,
        expected_by_field,
        now,
    )
    worker_payload_by_field = _reconciliation_worker_payload(run_by_field)
    try:
        kubernetes_by_field = await asyncio.to_thread(
            exact_worker_presence,
            worker_payload_by_field,
        )
        arq_by_field = await _arq_worker_presence(run_by_field)
    except ValueError as exc:
        raise StaleWorkerReconciliationConflict(str(exc)) from exc
    except Exception as exc:
        raise StaleWorkerReconciliationUnavailable("worker absence proof is unavailable") from exc
    _require_absent_worker_state(kubernetes_by_field, arq_by_field)
    return attempt_id, attempt_started_at, heartbeat_at


def _stale_worker_terminal_values(
    run_by_field: dict[str, Any],
    expected_by_field: dict[str, Any],
    *,
    attempt_id: str,
    attempt_started_at: str,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    absence_by_field = {
        "kubernetes_job_count": 0,
        "kubernetes_pod_count": 0,
        "arq_queue_member": False,
        "arq_job": False,
        "arq_retry": False,
        "arq_in_progress": False,
        "arq_result": False,
    }
    progress_by_field = {
        "unit": "run",
        "total": 1,
        "done": 1,
        "pct": 100,
        "message": "worker lifecycle lost",
        "attempt_id": attempt_id,
        "attempt_started_at": attempt_started_at,
    }
    error_by_field = {
        "code": "worker_lifecycle_lost",
        "message": "Worker lifecycle state disappeared before terminal status",
        "retryable": False,
        "observed_heartbeat_at": expected_by_field["expected_heartbeat"]
        .replace(tzinfo=dt.UTC)
        .isoformat(timespec="microseconds"),
        "attempt_id": attempt_id,
        "attempt_started_at": attempt_started_at,
        "absence": absence_by_field,
    }
    metrics_by_name = {
        **dict(run_by_field.get("metrics") or {}),
        "terminal_worker_reconciliation": absence_by_field,
    }
    return progress_by_field, error_by_field, metrics_by_name


async def _persist_stale_worker_failure(
    connection: Any,
    run_by_field: dict[str, Any],
    expected_by_field: dict[str, Any],
    *,
    now: dt.datetime,
    attempt_id: str,
    attempt_started_at: str,
    heartbeat_at: dt.datetime,
) -> dict[str, Any]:
    progress_by_field, error_by_field, metrics_by_name = _stale_worker_terminal_values(
        run_by_field,
        expected_by_field,
        attempt_id=attempt_id,
        attempt_started_at=attempt_started_at,
    )
    update_count = await connection.status(
        update(ImportRun)
        .where(
            ImportRun.run_id == run_by_field["run_id"],
            ImportRun.status == "running",
            ImportRun.heartbeat_at == heartbeat_at,
            ImportRun.progress["attempt_id"].as_string() == attempt_id,
            ImportRun.progress["attempt_started_at"].as_string() == attempt_started_at,
        )
        .values(
            status="failed",
            phase_detail="worker lifecycle lost",
            heartbeat_at=now,
            finished_at=now,
            progress=progress_by_field,
            metrics=preserve_delivery(ImportRun, metrics_by_name),
            error=error_by_field,
        )
    )
    if update_count != 1:
        raise StaleWorkerReconciliationConflict("run changed during reconciliation")
    return {
        **run_by_field,
        "status": "failed",
        "phase_detail": "worker lifecycle lost",
        "heartbeat_at": now,
        "finished_at": now,
        "progress": progress_by_field,
        "metrics": metrics_by_name,
        "error": error_by_field,
    }


async def reconcile_stale_worker_failure(
    run_id: str,
    request_by_field: dict[str, Any],
) -> dict[str, Any] | None:
    """Fail one exact stale run only after worker and queue absence proof."""

    normalized_run_id = str(run_id or "").strip()
    if not normalized_run_id:
        raise ValueError("run_id is required")
    expected_by_field = _validated_stale_worker_reconciliation(request_by_field)
    now = utc_now()
    async with db.acquire() as connection:
        await acquire_control_run_worker_action_lock(connection, normalized_run_id)
        run_by_field = await _locked_reconciliation_run(
            connection,
            normalized_run_id,
        )
        if run_by_field is None:
            return None
        if _is_same_lifecycle_lost_result(run_by_field, expected_by_field):
            return _stale_worker_receipt(run_by_field, reconciled=False)
        attempt_id, attempt_started_at, heartbeat_at = await _verified_absent_worker(
            run_by_field,
            expected_by_field,
            now,
        )
        updated_run_by_field = await _persist_stale_worker_failure(
            connection,
            run_by_field,
            expected_by_field,
            now=now,
            attempt_id=attempt_id,
            attempt_started_at=attempt_started_at,
            heartbeat_at=heartbeat_at,
        )

    public_run_by_field = normalize_run(updated_run_by_field)
    try:
        _write_run_live_progress(public_run_by_field, publish_event=False)
        enqueue_status_event(public_run_by_field)
    except Exception:
        logger.warning(
            "stale worker reconciliation event projection failed for %s",
            normalized_run_id,
            exc_info=True,
        )
    return _stale_worker_receipt(public_run_by_field, reconciled=True)


def _validated_terminal_queue_residue_request(
    payload: dict[str, Any],
) -> dict[str, str]:
    if type(payload) is not dict or set(payload) != _TERMINAL_QUEUE_RESIDUE_FIELDS:
        raise ValueError("request must contain exactly expected_importer and expected_status")
    if any(
        type(payload.get(name)) is not str or not payload[name] or payload[name] != payload[name].strip()
        for name in _TERMINAL_QUEUE_RESIDUE_FIELDS
    ):
        raise ValueError("expected_importer and expected_status must be non-empty strings")
    return payload


def _terminal_queue_residue_identity(
    run: dict[str, Any],
    expected: dict[str, str],
) -> tuple[str, str, str, str]:
    if run.get("importer") != expected["expected_importer"]:
        raise StaleWorkerReconciliationConflict("importer changed during queue residue reconciliation")
    if run.get("status") != expected["expected_status"]:
        raise StaleWorkerReconciliationConflict("run status changed during queue residue reconciliation")
    if run.get("status") not in TERMINAL_STATUSES:
        raise StaleWorkerReconciliationConflict("run is not terminal")
    if cms_registry_stop.is_request(expected):
        try:
            cms_registry_stop.terminal_proof(run, expected)
        except (ValueError, KeyError, TypeError) as error:
            raise StaleWorkerReconciliationConflict("CMS original terminal owner is unavailable or changed") from error
    elif run.get("importer") not in TERMINAL_QUEUE_RESIDUE_IMPORTERS:
        raise StaleWorkerReconciliationConflict("importer does not support deterministic queue residue reconciliation")
    run_id, importer, queue, job_id = _reconciliation_arq_identity(run)
    metrics = run.get("metrics") if isinstance(run.get("metrics"), dict) else {}
    if cms_registry_stop.is_request(expected) and (
        metrics.get("queue") != queue
        or metrics.get("job_id") != job_id
        or metrics.get("function") != _SINGLE_JOB_ADAPTERS[cms_registry_stop.IMPORTER]["function"]
    ):
        raise StaleWorkerReconciliationConflict("CMS persisted worker identity is incomplete or changed")
    persisted_queue = str(metrics.get("queue") or "").strip()
    if persisted_queue and persisted_queue != queue:
        raise StaleWorkerReconciliationConflict("persisted worker queue conflicts with importer adapter")
    return run_id, importer, queue, job_id


def _terminal_queue_residue_receipt(
    run: dict[str, Any],
    *,
    queue: str,
    job_id: str,
    evidence_by_field: dict[str, bool],
    was_removed: bool,
) -> dict[str, Any]:
    has_residue = evidence_by_field["queue_member"]
    return {
        "run_id": run["run_id"],
        "importer": run["importer"],
        "status": run["status"],
        "queue": queue,
        "job_id": job_id,
        "residue_found": has_residue,
        "removed": was_removed,
        "already_absent": not has_residue,
        "evidence": evidence_by_field,
    }


async def _reconcile_terminal_queue_member(
    pipe: Any,
    run: dict[str, Any],
    queue: str,
    job_id: str,
    arq_keys_by_field: tuple[tuple[str, str], ...],
) -> dict[str, Any]:
    arq_keys = tuple(key for _field, key in arq_keys_by_field)
    await pipe.watch(queue, *arq_keys)
    has_queue_member = await pipe.zscore(queue, job_id) is not None
    arq_key_presence_flags = [bool(await pipe.exists(key)) for key in arq_keys]
    evidence_by_field = {
        "queue_member": has_queue_member,
        **{
            field: is_present
            for (field, _key), is_present in zip(
                arq_keys_by_field,
                arq_key_presence_flags,
                strict=True,
            )
        },
    }
    has_executable_arq_state = any(evidence_by_field[field] for field in ("job", "retry", "in_progress"))
    if has_executable_arq_state or (has_queue_member and evidence_by_field["result"]):
        raise StaleWorkerReconciliationConflict("ARQ job state is present; refusing queue residue reconciliation")
    # A worker that selected the member before this ZREM cannot invoke the
    # importer without the job payload. It may record a terminal failure result;
    # with no queue/job/retry/in-progress state, that is safe absent evidence.
    pipe.multi()
    if not has_queue_member:
        pipe.ping()
        await pipe.execute()
        return _terminal_queue_residue_receipt(
            run,
            queue=queue,
            job_id=job_id,
            evidence_by_field=evidence_by_field,
            was_removed=False,
        )
    pipe.zrem(queue, job_id)
    transaction_results = await pipe.execute()
    if transaction_results != [1]:
        raise StaleWorkerReconciliationConflict("exact queue residue was not removed")
    return _terminal_queue_residue_receipt(
        run,
        queue=queue,
        job_id=job_id,
        evidence_by_field=evidence_by_field,
        was_removed=True,
    )


async def _reconcile_terminal_queue_member_from_pool(
    redis_pool: Any,
    run: dict[str, Any],
    queue: str,
    job_id: str,
    arq_keys_by_field: tuple[tuple[str, str], ...],
) -> dict[str, Any]:
    async with redis_pool.pipeline(transaction=True) as pipe:
        return await _reconcile_terminal_queue_member(
            pipe,
            run,
            queue,
            job_id,
            arq_keys_by_field,
        )


async def _remove_terminal_queue_residue(
    run: dict[str, Any],
    expected: dict[str, str],
) -> dict[str, Any]:
    _run_id, _importer, queue, job_id = _terminal_queue_residue_identity(run, expected)
    arq_keys_by_field = _arq_evidence_keys(job_id)
    redis_settings = build_redis_settings()
    redis_pool = None
    reconciliation_task = None
    try:
        async with asyncio.timeout(redis_settings.conn_timeout):
            redis_pool = await create_pool(
                redis_settings,
                job_serializer=serialize_job,
                job_deserializer=deserialize_job,
            )
            reconciliation_task = asyncio.create_task(
                _reconcile_terminal_queue_member_from_pool(
                    redis_pool,
                    run,
                    queue,
                    job_id,
                    arq_keys_by_field,
                )
            )
            reconciliation_task.add_done_callback(lambda task: None if task.cancelled() else task.exception())
            return await asyncio.shield(reconciliation_task)
    except WatchError as exc:
        raise StaleWorkerReconciliationConflict("ARQ state changed during reconciliation") from exc
    except StaleWorkerReconciliationConflict:
        raise
    except Exception as exc:
        raise StaleWorkerReconciliationUnavailable("queue residue proof is unavailable") from exc
    finally:
        if reconciliation_task is not None and not reconciliation_task.done():
            reconciliation_task.cancel()
        if redis_pool is not None:
            try:
                async with asyncio.timeout(redis_settings.conn_timeout):
                    await redis_pool.aclose(close_connection_pool=True)
            except Exception:
                logger.warning("terminal queue residue Redis close failed", exc_info=True)


async def reconcile_terminal_queue_residue(
    run_id: str,
    request_by_field: dict[str, Any],
) -> dict[str, Any] | None:
    """Remove one exact terminal run's orphaned ARQ queue member."""

    normalized_run_id = str(run_id or "").strip()
    if not normalized_run_id:
        raise ValueError("run_id is required")
    is_cms_request = cms_registry_stop.is_request(request_by_field)
    expected_by_field = (
        cms_registry_stop.validated_request(request_by_field, normalized_run_id)
        if is_cms_request
        else _validated_terminal_queue_residue_request(request_by_field)
    )
    async with db.acquire() as connection:
        await acquire_control_run_worker_action_lock(connection, normalized_run_id)
        run_by_field = await _locked_reconciliation_run(connection, normalized_run_id)
        if run_by_field is None:
            return None
        cms_proof = worker_presence = None
        if is_cms_request:
            _terminal_queue_residue_identity(run_by_field, expected_by_field)
            cms_proof = cms_registry_stop.terminal_proof(run_by_field, expected_by_field)
            try:
                worker_presence = cms_registry_stop.require_worker_presence(
                    await asyncio.to_thread(exact_worker_presence, _reconciliation_worker_payload(run_by_field))
                )
            except Exception as error:
                raise StaleWorkerReconciliationUnavailable("CMS exact worker stop proof is unavailable") from error
            if worker_presence["stopped"] is not True:
                raise StaleWorkerReconciliationConflict("CMS worker has not stopped")
        receipt = await _remove_terminal_queue_residue(
            run_by_field,
            expected_by_field,
        )
        return {**receipt, **cms_proof, "worker_presence": worker_presence} if cms_proof is not None else receipt


async def finalize_import_run(run_id: str, finalize_payload: dict[str, Any]) -> dict[str, Any] | None:
    """Dispatch and record the importer-specific finalization phase."""

    current_run = await get_import_run(run_id)
    if not current_run:
        return None
    if str(current_run.get("importer") or "") == "ptg":
        await require_not_wave_owned_run(db, run_id)
    importer = str(current_run.get("importer") or "").strip()
    if importer not in _FINISH_IMPORTERS:
        raise ValueError(f"importer does not support finalize: {importer}")
    if current_run.get("status") in TERMINAL_STATUSES:
        return current_run

    finish_params = _finish_params_for(importer, current_run, finalize_payload)
    finish_fn = _finish_function(importer)
    now = utc_now()
    finalizing_progress_by_field = {
        "unit": "run",
        "total": 1,
        "done": 0,
        "pct": 0,
        "message": "finalizing",
    }
    finalize_result = await finish_fn(**finish_params)
    run_metrics_by_name = dict(current_run.get("metrics") or {})
    run_metrics_by_name["finalize"] = finalize_result if isinstance(finalize_result, dict) else {"queued": True}
    await db.execute(
        update(ImportRun)
        .where(ImportRun.run_id == run_id)
        .values(
            status="finalizing",
            phase_detail="finalize enqueued",
            heartbeat_at=now,
            progress=finalizing_progress_by_field,
            metrics=run_metrics_by_name,
            import_id=finish_params.get("import_id"),
        )
    )
    return await get_import_run(run_id)


async def find_active_run_by_idempotency_key(
    importer: str,
    idempotency_key: str,
) -> dict[str, Any] | None:
    """Find the active importer run that owns an idempotency key."""

    result = await db.execute(
        select(ImportRun)
        .where(ImportRun.importer == importer)
        .where(ImportRun.idempotency_key == idempotency_key)
        .where(ImportRun.status.in_(ACTIVE_STATUSES))
        .limit(1)
    )
    row = result.scalar_one_or_none()
    return normalize_run(row) if row else None


async def find_importer_run_by_idempotency_key(
    importer: str,
    idempotency_key: str,
) -> dict[str, Any] | None:
    """Find the durable all-status owner for a scoped idempotency key."""

    result = await db.execute(
        select(ImportRun)
        .where(ImportRun.importer == importer)
        .where(ImportRun.idempotency_key == idempotency_key)
        .limit(1)
    )
    row = result.scalar_one_or_none()
    if row is None:
        return None
    run = normalize_run(row)
    return await settle_pending_pricing_run(run) or run


async def _idempotent_import_run(
    importer: str,
    idempotency_key: str,
    *,
    params: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    if importer == "code-sets":
        published = await db.execute(
            select(ImportRun)
            .where(
                ImportRun.importer == importer,
                ImportRun.idempotency_key == idempotency_key,
                or_(
                    ImportRun.status.in_(ACTIVE_STATUSES),
                    ImportRun.metrics["code_sets_mutable_publication"].as_string().is_not(None),
                ),
            )
            .limit(1)
        )
        existing = published.scalar_one_or_none()
        return normalize_run(existing) if existing is not None else None
    if importer == "massachusetts-borim-profile":
        existing = await find_importer_run_by_idempotency_key(importer, idempotency_key)
        if (params or {}).get("reprocess_from") is not None or ((existing or {}).get("params") or {}).get(
            "reprocess_from"
        ) is not None:
            return existing
    if importer in ALL_STATUS_IDEMPOTENCY_IMPORTERS:
        existing = await find_importer_run_by_idempotency_key(importer, idempotency_key)
        _validate_registry_cms_source_params(importer, params, existing)
        return existing
    existing = await find_active_run_by_idempotency_key(importer, idempotency_key)
    if existing:
        await recheck_collection_replay(params or {}, existing)
    return existing


def _validate_registry_cms_source_params(importer, params, existing=None):
    """Reject event/configuration overrides before durable admission or queue access."""
    if importer == "registry-publication-worker":
        from process.registry_publication_worker import validate_membership_refresh_worker_params

        validate_membership_refresh_worker_params(params)
        if existing is not None:
            validate_membership_refresh_worker_params(existing.get("params"))
            if existing.get("importer") != importer or existing.get("params") != params:
                raise ValueError("registry_membership_refresh_worker_identity_mismatch")

    if importer == "registry-fhir-catalog-sync":
        from process.registry_fhir_catalog_worker import validate_fhir_catalog_sync_params

        validate_fhir_catalog_sync_params(params)
        if existing is not None and (existing.get("importer") != importer or existing.get("params") != params):
            raise ValueError("registry_fhir_catalog_sync_parameters_invalid")
    if importer == "registry-source-check":
        from process.registry_source_check import validate_registry_source_check_scope

        validate_registry_source_check_scope(params)
        if existing is not None and (existing.get("importer") != importer or existing.get("params") != params):
            raise ValueError("registry_source_check_scope_mismatch")
    if importer == "registry-ptg-source-worker":
        from process.registry_ptg_source_worker import validate_registry_ptg_source_event

        validate_registry_ptg_source_event(params)
        if existing is not None:
            previous = existing.get("params")
            validate_registry_ptg_source_event(previous)
            if existing.get("importer") != importer or previous != params:
                raise ValueError("registry_ptg_source_event_identity_mismatch")
    if importer == "registry-aca-source-worker":
        from process.registry_aca_source_worker import validate_registry_aca_source_event

        validate_registry_aca_source_event(params)
        if existing is not None:
            previous = existing.get("params")
            validate_registry_aca_source_event(previous)
            if existing.get("importer") != importer or previous != params:
                raise ValueError("registry_aca_source_event_identity_mismatch")
    if importer == "registry-cms-source-worker":
        from process.registry_cms_source_worker import validate_registry_cms_source_event

        validate_registry_cms_source_event(params)
        if existing is not None:
            previous_params = existing.get("params")
            validate_registry_cms_source_event(previous_params)
            if existing.get("importer") != importer or previous_params != params:
                raise ValueError("registry_cms_source_event_identity_mismatch")


def _validate_massachusetts_request(importer, params, existing=None):
    """Do not silently substitute another acquisition mode for a MA request."""
    if importer != "massachusetts-borim-profile":
        return
    from process.massachusetts_profile import validate_request_parameters

    scope = validate_request_parameters(params)
    if existing is not None and scope != validate_request_parameters(existing.get("params") or {}):
        raise ValueError("massachusetts_profile_existing_request_mismatch")


async def find_earliest_active_run_by_importer(importer: str) -> dict[str, Any] | None:
    """Return the earliest active run for an importer."""

    result = await db.execute(
        select(ImportRun)
        .where(ImportRun.importer == importer)
        .where(ImportRun.status.in_(ACTIVE_STATUSES))
        .order_by(ImportRun.created_at.asc())
        .limit(1)
    )
    row = result.scalar_one_or_none()
    return normalize_run(row) if row else None


async def find_active_runs_by_importer(importer: str) -> list[dict[str, Any]]:
    """Return every active run for an importer in admission order."""
    result = await db.execute(
        select(ImportRun)
        .where(ImportRun.importer == importer)
        .where(ImportRun.status.in_(ACTIVE_STATUSES))
        .order_by(ImportRun.created_at.asc())
    )
    return [normalize_run(row) for row in result.scalars().all()]


_PROVIDER_DIRECTORY_ADMISSION_LOCK_KEY = "import-run-admission:provider-directory-fhir"
_HOSPITAL_PRICE_ADMISSION_LOCK_KEY = "import-run-admission:hospital-prices"
_MAX_PER_HOSPITAL_ADMISSION_LOCKS = 64
_NPI_ADMISSION_LOCK_KEY = "import-run-admission:npi"
_PROVIDER_DIRECTORY_ACQUISITION = "acquisition"
_PROVIDER_DIRECTORY_SCOPED_ARTIFACT = "scoped_artifact"
_PROVIDER_DIRECTORY_SCOPED_RELATION_ARTIFACT = "scoped_relation_artifact"
_PROVIDER_DIRECTORY_SCOPED_SEED = "scoped_seed"
_PROVIDER_DIRECTORY_GLOBAL_PROFILE = "global_profile"
_PROVIDER_DIRECTORY_EXCLUSIVE = "exclusive"
_PROVIDER_DIRECTORY_RELATION_ARTIFACT_TARGETS = frozenset(
    {
        "dataset_network_plan",
        "dataset_affiliation_organization",
    }
)


def _normalize_connection_run(connection_row: Any) -> dict[str, Any]:
    mapping = getattr(connection_row, "_mapping", None)
    return normalize_run(dict(mapping) if mapping is not None else connection_row)


async def _active_idempotency_run(
    connection: Any,
    importer: str,
    idempotency_key: str,
) -> dict[str, Any] | None:
    statement = (
        select(ImportRun.__table__)
        .where(ImportRun.importer == importer)
        .where(ImportRun.idempotency_key == idempotency_key)
        .where(ImportRun.status.in_(ACTIVE_STATUSES))
        .limit(1)
    )
    active_rows = await connection.all(statement)
    return _normalize_connection_run(active_rows[0]) if active_rows else None


async def _active_ptg_source_file_replay(
    connection: Any,
    source_file_import_id: str,
) -> dict[str, Any] | None:
    """Return an active ordinary PTG run for an immutable source replay."""

    statement = (
        select(ImportRun.__table__)
        .where(ImportRun.importer == "ptg")
        .where(ImportRun.source_file_import_id == source_file_import_id)
        .where(ImportRun.status.in_(ACTIVE_STATUSES))
        .order_by(ImportRun.created_at.asc())
        .limit(2)
    )
    active_rows = await connection.all(statement)
    for active_row in active_rows:
        active_run = _normalize_connection_run(active_row)
        if not await is_ptg_wave_owned_run(
            connection,
            str(active_run.get("run_id") or ""),
        ):
            return active_run
    return None


async def _provider_directory_retry_child(connection: Any, retry_of_run_id: str) -> dict[str, Any] | None:
    statement = (
        select(ImportRun.__table__)
        .where(ImportRun.importer == "provider-directory-fhir")
        .where(ImportRun.retry_of_run_id == retry_of_run_id)
        .limit(1)
    )
    child_rows = await connection.all(statement)
    return _normalize_connection_run(child_rows[0]) if child_rows else None


async def _require_provider_directory_retained_reset_policy(connection: Any, import_row: dict[str, Any]) -> None:
    """Keep direct retry creation from weakening a retained ancestor's policy."""
    ancestors = retained_pagination_ancestor_ids(import_row)
    if not ancestors:
        return
    rows = await connection.all(
        select(ImportRun.__table__)
        .where(ImportRun.importer == "provider-directory-fhir")
        .where(ImportRun.run_id.in_(ancestors))
    )
    retained_runs = [_normalize_connection_run(row) for row in rows]
    require_retained_pagination_reset_policy(import_row["params"], ancestors, retained_runs)


async def _active_importer_runs(connection: Any, importer: str) -> list[dict[str, Any]]:
    statement = (
        select(ImportRun.__table__)
        .where(ImportRun.importer == importer)
        .where(ImportRun.status.in_(ACTIVE_STATUSES))
        .order_by(ImportRun.created_at.asc())
    )
    active_rows = await connection.all(statement)
    return [_normalize_connection_run(active_row) for active_row in active_rows]


def _canonical_provider_directory_endpoint_scope(value: Any) -> str | None:
    from urllib.parse import urlsplit

    raw_scope = str(value or "").strip().rstrip("/")
    if not raw_scope:
        return None
    parsed_scope = urlsplit(raw_scope)
    if (
        parsed_scope.scheme != "https"
        or not parsed_scope.netloc
        or parsed_scope.username
        or parsed_scope.password
        or parsed_scope.query
        or parsed_scope.fragment
    ):
        return None
    canonical_scope = f"https://{parsed_scope.netloc.lower()}{parsed_scope.path.rstrip('/')}"
    return canonical_scope if raw_scope == canonical_scope else None


def _provider_directory_acquisition_scope(
    params: dict[str, Any],
    metrics: dict[str, Any] | None = None,
) -> tuple[frozenset[str], str] | None:
    if params.get("import_resources") is not True:
        return None
    exclusive_flags = (
        "stale_cleanup",
        "publish_artifacts",
        "publish_after_acquisition",
        "publish_corroboration",
    )
    if any(params.get(flag_name) is not False for flag_name in exclusive_flags):
        return None
    incompatible_modes = (
        "canonical_backfill_only",
        "contact_backfill_only",
        "publish_artifacts_only",
        "seed_only",
    )
    if any(params.get(flag_name) for flag_name in incompatible_modes):
        return None
    try:
        source_concurrency = int(params.get("source_concurrency") or 1)
    except TypeError, ValueError:
        return None
    if source_concurrency != 1:
        return None
    source_ids = _provider_directory_source_ids(params.get("source_ids"))
    if source_ids is None:
        return None
    raw_endpoint_scope = str(params.get("provider_directory_endpoint_scope") or "").strip()
    endpoint_scopes = set()
    if raw_endpoint_scope:
        endpoint_scope = _canonical_provider_directory_endpoint_scope(raw_endpoint_scope)
        if endpoint_scope is None:
            return None
        endpoint_scopes.add(endpoint_scope)
    else:
        active_groups = (metrics or {}).get("active_source_groups")
        if isinstance(active_groups, list):
            for active_group in active_groups:
                if not isinstance(active_group, dict) or not active_group.get("api_base"):
                    continue
                endpoint_scope = _canonical_provider_directory_endpoint_scope(active_group["api_base"])
                if endpoint_scope is None:
                    return None
                endpoint_scopes.add(endpoint_scope)
    if len(endpoint_scopes) != 1:
        return None
    return source_ids, endpoint_scopes.pop()


def _provider_directory_source_ids(source_values: Any) -> frozenset[str] | None:
    if not isinstance(source_values, list) or not source_values:
        return None
    if any(not isinstance(source_id, str) or not source_id.strip() for source_id in source_values):
        return None
    source_ids = frozenset(source_id.strip() for source_id in source_values)
    return source_ids if len(source_ids) == len(source_values) else None


def _provider_directory_artifact_scope(params: dict[str, Any]) -> frozenset[str] | None:
    if params.get("publish_artifacts_only") is not True:
        return None
    incompatible_flags = (
        "import_resources",
        "canonical_backfill_only",
        "contact_backfill_only",
        "refresh_preset",
        "seed_only",
        "stale_cleanup",
        "publish_after_acquisition",
        "publish_artifacts",
        "full_address_artifact_rebuild",
    )
    if any(params.get(flag_name) for flag_name in incompatible_flags):
        return None
    return _provider_directory_source_ids(params.get("source_ids"))


def _provider_directory_relation_artifact_targets(
    params: dict[str, Any],
) -> frozenset[str] | None:
    """Return exact source-local relation targets or fail closed."""

    publish_corroboration = params.get("publish_corroboration")
    if publish_corroboration is not None and publish_corroboration is not False:
        return None
    raw_targets = params.get("publish_artifacts_targets")
    if not isinstance(raw_targets, str):
        return None
    target_values = [target.strip() for target in raw_targets.split(",")]
    if (
        not target_values
        or any(not target for target in target_values)
        or len(target_values) != len(set(target_values))
    ):
        return None
    targets = frozenset(target_values)
    if not targets.issubset(_PROVIDER_DIRECTORY_RELATION_ARTIFACT_TARGETS):
        return None
    return targets


def _provider_directory_seed_scope(params: dict[str, Any]) -> frozenset[str] | None:
    """Return exact source IDs for a metadata-only, non-cleanup seed run."""
    if params.get("seed_only") is not True:
        return None
    incompatible_flags = (
        "import_resources",
        "canonical_backfill_only",
        "contact_backfill_only",
        "dataset_rehydrate_only",
        "publish_artifacts_only",
        "publish_artifacts",
        "publish_after_acquisition",
        "publish_corroboration",
        "full_refresh",
        "stale_cleanup",
        "refresh_preset",
        "preset",
    )
    if any(params.get(flag_name) for flag_name in incompatible_flags):
        return None
    return _provider_directory_source_ids(params.get("source_ids"))


def _provider_directory_operation(
    params: dict[str, Any],
    metrics: dict[str, Any] | None = None,
) -> tuple[str, frozenset[str], str | None]:
    from api.provider_directory_sources import delta_directory_operation
    from process.provider_directory_profile_fast_builder import ordinary_rebuild_or_rekey_operation
    from process.provider_directory_serving_recovery import is_recovery_request

    if (delta_operation := delta_directory_operation(params, _is_current_version_census_control)) is not None:
        return delta_operation
    if is_recovery_request("provider-directory-fhir", params):
        return _PROVIDER_DIRECTORY_SCOPED_ARTIFACT, _provider_directory_source_ids(params["source_ids"]), None
    if (ordinary_op := ordinary_rebuild_or_rekey_operation(params, _PROVIDER_DIRECTORY_SCOPED_ARTIFACT)) is not None:
        return ordinary_op
    if _is_current_version_census_control(params):
        return _PROVIDER_DIRECTORY_EXCLUSIVE, frozenset(), None
    if any(
        field_name in params
        for field_name in (
            "provider_directory_profile_contract_id",
            "provider_directory_profile_generation",
            "provider_directory_profile_selection_attestation",
        )
    ):
        try:
            validated_profile_execution(params)
        except ProviderDirectoryProfileSelectionError:
            return _PROVIDER_DIRECTORY_EXCLUSIVE, frozenset(), None
        return _PROVIDER_DIRECTORY_GLOBAL_PROFILE, frozenset(), None
    acquisition_scope = _provider_directory_acquisition_scope(params, metrics)
    if acquisition_scope is not None:
        source_ids, endpoint_scope = acquisition_scope
        return _PROVIDER_DIRECTORY_ACQUISITION, source_ids, endpoint_scope
    artifact_source_ids = _provider_directory_artifact_scope(params)
    if artifact_source_ids is not None:
        if _provider_directory_relation_artifact_targets(params) is not None:
            return (
                _PROVIDER_DIRECTORY_SCOPED_RELATION_ARTIFACT,
                artifact_source_ids,
                None,
            )
        return _PROVIDER_DIRECTORY_SCOPED_ARTIFACT, artifact_source_ids, None
    seed_source_ids = _provider_directory_seed_scope(params)
    if seed_source_ids is not None:
        return _PROVIDER_DIRECTORY_SCOPED_SEED, seed_source_ids, None
    return _PROVIDER_DIRECTORY_EXCLUSIVE, frozenset(), None


def _is_current_version_census_control(params: dict[str, Any]) -> bool:
    raw_strategy = params.get("provider_directory_acquisition_strategy")
    strategies = {
        _PROVIDER_DIRECTORY_CURRENT_VERSION_CENSUS_STRATEGY,
        _PROVIDER_DIRECTORY_SERVER_ISSUED_SUBSET_STRATEGY,
    }
    return raw_strategy in strategies or (isinstance(raw_strategy, str) and raw_strategy.strip() in strategies)


def _reject_control_current_version_census(
    importer: str,
    params: dict[str, Any],
) -> None:
    """Keep the current-version census on its reviewed CLI path."""

    raw_cutoff = params.get("provider_directory_census_cutoff")
    if importer == "provider-directory-fhir" and (
        _is_current_version_census_control(params) or raw_cutoff not in (None, "")
    ):
        raise ValueError("provider_directory_current_version_census_control_api_disabled")


def _classified_provider_directory_runs(
    active_runs: list[dict[str, Any]],
) -> tuple[
    dict[str, Any] | None,
    list[
        tuple[
            dict[str, Any],
            tuple[str, frozenset[str], str | None],
        ]
    ],
]:
    classified_runs = []
    for active_run in active_runs:
        active_params = active_run.get("params")
        if not isinstance(active_params, dict):
            return active_run, []
        active_metrics = active_run.get("metrics")
        if not isinstance(active_metrics, dict):
            active_metrics = None
        operation = _provider_directory_operation(
            active_params,
            active_metrics,
        )
        if operation[0] == _PROVIDER_DIRECTORY_EXCLUSIVE:
            return active_run, []
        classified_runs.append((active_run, operation))
    return None, classified_runs


def _has_provider_directory_operation_conflict(
    requested_operation: tuple[str, frozenset[str], str | None],
    active_operation: tuple[str, frozenset[str], str | None],
) -> bool:
    requested_kind, requested_source_ids, requested_endpoint = requested_operation
    active_kind, active_source_ids, active_endpoint = active_operation
    if requested_endpoint is not None and requested_endpoint == active_endpoint:
        return True
    scoped_artifact_kinds = {
        _PROVIDER_DIRECTORY_SCOPED_ARTIFACT,
        _PROVIDER_DIRECTORY_SCOPED_RELATION_ARTIFACT,
    }
    profile_conflict_kinds = {
        _PROVIDER_DIRECTORY_GLOBAL_PROFILE,
        *scoped_artifact_kinds,
        _PROVIDER_DIRECTORY_SCOPED_SEED,
    }
    if "profile_rebuild" in (requested_kind, active_kind):
        return {requested_kind, active_kind} <= {"profile_rebuild", _PROVIDER_DIRECTORY_GLOBAL_PROFILE}
    if requested_kind == _PROVIDER_DIRECTORY_GLOBAL_PROFILE:
        return active_kind in profile_conflict_kinds
    if active_kind == _PROVIDER_DIRECTORY_GLOBAL_PROFILE:
        return requested_kind in {
            *scoped_artifact_kinds,
            _PROVIDER_DIRECTORY_SCOPED_SEED,
        }
    if requested_kind == _PROVIDER_DIRECTORY_SCOPED_RELATION_ARTIFACT:
        return active_kind == _PROVIDER_DIRECTORY_SCOPED_ARTIFACT or not requested_source_ids.isdisjoint(
            active_source_ids
        )
    if requested_kind == _PROVIDER_DIRECTORY_SCOPED_ARTIFACT:
        return active_kind in scoped_artifact_kinds or not requested_source_ids.isdisjoint(active_source_ids)
    if requested_kind == _PROVIDER_DIRECTORY_SCOPED_SEED:
        return not requested_source_ids.isdisjoint(active_source_ids)
    if active_kind in {
        *scoped_artifact_kinds,
        _PROVIDER_DIRECTORY_SCOPED_SEED,
    }:
        return not requested_source_ids.isdisjoint(active_source_ids)
    return not requested_source_ids.isdisjoint(active_source_ids) or requested_endpoint == active_endpoint


def _provider_directory_blocking_run(
    params: dict[str, Any],
    active_runs: list[dict[str, Any]],
) -> dict[str, Any] | None:
    """Return the first active run that conflicts with the requested operation."""
    if not active_runs:
        return None
    requested_kind, requested_source_ids, requested_endpoint = _provider_directory_operation(params)
    if requested_kind == _PROVIDER_DIRECTORY_EXCLUSIVE:
        return active_runs[0]
    blocking_run, classified_active_runs = _classified_provider_directory_runs(active_runs)
    if blocking_run is not None:
        return blocking_run
    active_acquisitions = [
        (active_run, operation)
        for active_run, operation in classified_active_runs
        if operation[0] == _PROVIDER_DIRECTORY_ACQUISITION
    ]
    if (
        requested_kind == _PROVIDER_DIRECTORY_ACQUISITION
        and len(active_acquisitions) >= _provider_directory_max_active()
    ):
        return active_acquisitions[0][0]

    requested_operation = (
        requested_kind,
        requested_source_ids,
        requested_endpoint,
    )
    for active_run, active_operation in classified_active_runs:
        if _has_provider_directory_operation_conflict(
            requested_operation,
            active_operation,
        ):
            return active_run
    return None


def _provider_directory_max_active() -> int:
    raw_limit = os.getenv("HLTHPRT_PROVIDER_DIRECTORY_MAX_ACTIVE", "").strip()
    try:
        configured_limit = int(raw_limit) if raw_limit else None
    except ValueError:
        configured_limit = None
    return configured_limit if configured_limit is not None and configured_limit > 0 else 2


def _is_parallel_active_importer_run_allowed(
    importer: str,
    payload: dict[str, Any],
    idempotency_key: str | None,
) -> bool:
    if factor_admission.is_factor_build(importer, payload.get("params")):
        # The final serializable transaction checks the release slot.
        return True
    if importer == "ptg-candidate-audit":
        return is_parallel_ptg_candidate_audit_allowed(payload, idempotency_key)
    if importer != "ptg":
        return False
    source_file_import_id = str(payload.get("source_file_import_id") or "").strip()
    return bool(source_file_import_id and idempotency_key)


def _hospital_price_scope(params: Any) -> frozenset[str] | None:
    """Return selected hospital IDs, or None for an all/unknown scope."""

    if not isinstance(params, dict) or params.get("all_hospitals") is True:
        return None
    hospital_id = str(params.get("hospital_id") or "").strip()
    if hospital_id:
        return frozenset({hospital_id})
    hospital_ids = params.get("hospital_ids")
    if not isinstance(hospital_ids, list):
        return None
    selected_ids = frozenset(str(selected_id).strip() for selected_id in hospital_ids if str(selected_id).strip())
    return selected_ids or None


def _hospital_price_blocking_run(
    params: dict[str, Any],
    active_runs: list[dict[str, Any]],
) -> dict[str, Any] | None:
    requested_scope = _hospital_price_scope(params)
    for active_run in active_runs:
        active_scope = _hospital_price_scope(active_run.get("params"))
        if requested_scope is None or active_scope is None or not requested_scope.isdisjoint(active_scope):
            return active_run
    return None


def _is_exact_hospital_price_replay(
    import_row: dict[str, Any],
    active_run: dict[str, Any],
) -> bool:
    requested_params = import_row.get("params")
    active_params = active_run.get("params")
    if (
        active_run.get("importer") != "hospital-prices"
        or not isinstance(requested_params, dict)
        or not isinstance(active_params, dict)
    ):
        return False
    if requested_params.get("all_hospitals") is True:
        return active_params.get("all_hospitals") is True
    requested_scope = _hospital_price_scope(requested_params)
    return requested_scope is not None and requested_scope == _hospital_price_scope(active_params)


def _validate_provider_directory_profile_execution_params(
    importer: str,
    params: dict[str, Any],
) -> None:
    """Reject malformed proof-bearing Provider Directory work before admission."""
    from api.provider_directory_control_params import validate_provider_directory_params

    validate_provider_directory_params(importer, params, profile_validator=validated_profile_execution)


def _validate_hospital_price_admission(params: dict[str, Any]) -> dict[str, Any]:
    hospitals = selected_hospital_hpt_registry(params)
    configured_resource_limits(hospital_price_artifact_store(), len(locator_groups(hospitals)))
    if params.get("all_hospitals") is True:
        return dict(params)
    return {
        **{name: value for name, value in params.items() if name not in {"hospital_id", "hospital_ids"}},
        "hospital_ids": [hospital["hospital_id"] for hospital in hospitals],
    }


async def _validate_hospital_price_params(importer: str, params: dict[str, Any]) -> dict[str, Any] | None:
    if importer != "hospital-prices":
        return None
    try:
        return await asyncio.to_thread(_validate_hospital_price_admission, params)
    except ValueError as exc:
        raise ValueError(str(exc)) from exc


def _normalize_triggered_by(value: Any) -> str:
    triggered_by = str(value or "api").strip() or "api"
    return triggered_by[:MAX_TRIGGERED_BY_LENGTH].rstrip("-_:. ") or "api"


async def _admit_provider_directory_run(import_row: dict[str, Any]) -> dict[str, Any] | None:
    async with db.acquire() as connection:
        await connection.scalar(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:lock_key, 0))"),
            lock_key=_PROVIDER_DIRECTORY_ADMISSION_LOCK_KEY,
        )
        retry_of_run_id = import_row.get("retry_of_run_id")
        if retry_of_run_id:
            retry_child = await _provider_directory_retry_child(connection, str(retry_of_run_id))
            if retry_child:
                return retry_child
        idempotency_key = import_row.get("idempotency_key")
        if idempotency_key:
            active_run = await _active_idempotency_run(
                connection,
                "provider-directory-fhir",
                str(idempotency_key),
            )
            if active_run:
                return active_run
        await _require_provider_directory_retained_reset_policy(connection, import_row)
        active_runs = await _active_importer_runs(connection, "provider-directory-fhir")
        blocking_run = _provider_directory_blocking_run(import_row["params"], active_runs)
        if blocking_run:
            return blocking_run
        await connection.status(insert(ImportRun).values(**import_row))
    return None


async def _admit_hospital_price_run(
    import_row: dict[str, Any],
) -> dict[str, Any] | None:
    """Atomically compare hospital scope and insert an independent run."""

    async with db.acquire() as connection:
        hospital_ids = _hospital_price_scope(import_row["params"])
        use_per_hospital_locks = hospital_ids is not None and len(hospital_ids) <= _MAX_PER_HOSPITAL_ADMISSION_LOCKS
        await connection.scalar(
            text(
                "SELECT pg_advisory_xact_lock"
                f"{'_shared' if use_per_hospital_locks else ''}"
                "(hashtextextended(:lock_key, 0))"
            ),
            lock_key=_HOSPITAL_PRICE_ADMISSION_LOCK_KEY,
        )
        if use_per_hospital_locks:
            for hospital_id in sorted(hospital_ids):
                await connection.scalar(
                    text("SELECT pg_advisory_xact_lock(hashtextextended(:lock_key, 0))"),
                    lock_key=f"{_HOSPITAL_PRICE_ADMISSION_LOCK_KEY}:{hospital_id}",
                )
        idempotency_key = import_row.get("idempotency_key")
        if idempotency_key:
            active_run = await _active_idempotency_run(
                connection,
                "hospital-prices",
                str(idempotency_key),
            )
            if active_run:
                if _is_exact_hospital_price_replay(import_row, active_run):
                    return active_run
                raise ValueError("hospital-price idempotency key belongs to a different import request")
        active_runs = await _active_importer_runs(connection, "hospital-prices")
        blocking_run = _hospital_price_blocking_run(
            import_row["params"],
            active_runs,
        )
        if blocking_run:
            return blocking_run
        await connection.status(insert(ImportRun).values(**import_row))
    return None


async def _admit_ptg_source_file_run(
    import_row: dict[str, Any],
) -> dict[str, Any] | None:
    """Bind immutable input and insert control lifecycle state atomically."""
    async with db.acquire() as connection:
        source_file_import_id = source_file_import_id_from_payload(
            import_row,
            required=True,
        )
        await require_source_attempt_capabilities(
            connection,
            require_attempt_authority=False,
        )
        await guard_source_attempt(
            connection,
            source_file_import_id=source_file_import_id,
        )
        await acquire_ptg_admission_lock(connection)
        idempotency_key = import_row.get("idempotency_key")
        source_replay = await _locked_ptg_source_replay(
            connection,
            import_row,
            source_file_import_id=source_file_import_id,
        )
        if source_replay:
            return source_replay
        # A binding-verified ordinary replay above is read-only. All new work
        # must clear the exact-wave capacity fence before it can insert a
        # frozen binding.
        await require_no_capacity_owning_wave(connection)
        await recheck_collection_attempt(connection, import_row["params"], source_file_import_id)
        await insert_or_compare_frozen_binding(
            connection,
            import_row["params"],
        )
        if not _is_parallel_active_importer_run_allowed(
            "ptg",
            import_row,
            (str(idempotency_key) if idempotency_key is not None else None),
        ):
            active_runs = await _active_importer_runs(connection, "ptg")
            if active_runs:
                await recheck_collection_replay(import_row["params"], active_runs[0], connection=connection)
                return active_runs[0]
        await connection.status(insert(ImportRun).values(**import_row))
        await record_source_attempt_event(
            connection,
            source_file_import_id=source_file_import_id,
            event_kind=("retry_admitted" if import_row.get("retry_of_run_id") else "start_admitted"),
            outer_run=import_row,
        )
    return None


async def _wave_fenced_importer_conflict(
    connection: Any,
    import_row: dict[str, Any],
    *,
    importer_name: str,
    idempotency_str: str | None,
) -> dict[str, Any] | None:
    """Return an active conflicting run for one wave-fenced importer request."""
    return await wave_fenced_importer_conflict(
        connection,
        import_row,
        importer_name=importer_name,
        idempotency_str=idempotency_str,
        allow_parallel=_is_parallel_active_importer_run_allowed,
        list_active_runs=_active_importer_runs,
        find_earliest_active=find_earliest_active_run_by_importer,
        recheck_replay=recheck_collection_replay,
    )


async def _admit_wave_fenced_import_run(
    import_row: dict[str, Any],
) -> dict[str, Any] | None:
    """Serialize ordinary PTG-family admission against an exact-wave owner."""

    async with db.acquire() as connection:
        await acquire_ptg_admission_lock(connection)
        await require_no_capacity_owning_wave(connection)
        idempotency_key = import_row.get("idempotency_key")
        importer_name = str(import_row["importer"])
        request_params = import_row.get("params") or {}
        if idempotency_key:
            existing = await find_active_run_by_idempotency_key(importer_name, str(idempotency_key))
            if existing:
                await recheck_collection_replay(request_params, existing, connection=connection)
                return existing
            active_run = await _active_idempotency_run(connection, importer_name, str(idempotency_key))
            if active_run:
                await recheck_collection_replay(request_params, active_run, connection=connection)
                return active_run
        conflict_run = await _wave_fenced_importer_conflict(
            connection,
            import_row,
            importer_name=importer_name,
            idempotency_str=(str(idempotency_key) if idempotency_key else None),
        )
        if conflict_run is not None:
            return conflict_run
        if importer_name == "ptg":
            await recheck_collection_attempt(connection, request_params, request_params.get("import_id"))
        await connection.status(insert(ImportRun).values(**import_row))
    return None


async def _admit_npi_import_run(
    import_row: dict[str, Any],
) -> dict[str, Any] | None:
    """Serialize NPI admission so only one active run can reach its worker."""

    async with db.acquire() as connection:
        await connection.scalar(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:lock_key, 0))"),
            lock_key=_NPI_ADMISSION_LOCK_KEY,
        )
        idempotency_key = import_row.get("idempotency_key")
        if idempotency_key:
            active_run = await _active_idempotency_run(
                connection,
                "npi",
                str(idempotency_key),
            )
            if active_run:
                return active_run
        active_runs = await _active_importer_runs(connection, "npi")
        if active_runs:
            return active_runs[0]
        await connection.status(insert(ImportRun).values(**import_row))
    return None


async def _admit_massachusetts_import_run(import_row: dict[str, Any]) -> dict[str, Any] | None:
    """Keep retained keys bound to their original mode across terminal races."""
    importer = "massachusetts-borim-profile"
    params = import_row["params"]
    async with db.acquire() as connection:
        await connection.scalar(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:lock_key, 0))"),
            lock_key=f"{ImportRun.__table__.schema}.{importer}.admission",
        )
        if import_row.get("idempotency_key"):
            owners = await connection.all(
                select(ImportRun.__table__).where(
                    ImportRun.importer == importer, ImportRun.idempotency_key == import_row["idempotency_key"]
                )
            )
            for owner in owners:
                existing = _normalize_connection_run(owner)
                if (
                    params.get("reprocess_from") is not None
                    or (existing.get("params") or {}).get("reprocess_from") is not None
                    or existing["status"] in ACTIVE_STATUSES
                ):
                    _validate_massachusetts_request(importer, params, existing)
                    return existing
        active_runs = await _active_importer_runs(connection, importer)
        if active_runs:
            _validate_massachusetts_request(importer, params, active_runs[0])
            return active_runs[0]
        await connection.status(insert(ImportRun).values(**import_row))
    return None


async def _admit_import_row(
    importer: str,
    import_run_values_by_name: dict[str, Any],
    *,
    is_ptg_source_file_admission: bool,
) -> dict[str, Any] | None:
    if importer == "provider-directory-fhir":
        return await _admit_provider_directory_run(import_run_values_by_name)
    if importer == "hospital-prices":
        return await _admit_hospital_price_run(import_run_values_by_name)
    if is_ptg_source_file_admission:
        return await _admit_ptg_source_file_run(import_run_values_by_name)
    if importer in PTG_WAVE_FENCED_IMPORTERS:
        return await _admit_wave_fenced_import_run(import_run_values_by_name)
    if importer == "npi":
        return await _admit_npi_import_run(import_run_values_by_name)
    if importer == "massachusetts-borim-profile":
        return await _admit_massachusetts_import_run(import_run_values_by_name)
    pricing_admission.require_pricing_admission(import_run_values_by_name)
    if importer == "plan-pricing-projection":
        return await factor_admission.admit_projection_build(import_run_values_by_name, ACTIVE_STATUSES)
    await db.execute(insert(ImportRun).values(**import_run_values_by_name))
    return None


async def _import_replay_response(run, request):
    """Only an exact pricing replay may deliver a pending release's job."""
    current = normalize_run(run)
    if request.get("idempotency_key") and request["idempotency_key"] == current.get("idempotency_key"):
        return await factor_admission.deliver_pending_factor_run(current), False
    return current, False


async def create_import_run(
    request_payload_map: dict[str, Any],
) -> tuple[dict[str, Any], bool]:
    """Create and enqueue an import run unless admission deduplicates it."""

    importer = str(request_payload_map.get("importer") or "").strip()
    if importer not in importer_names():
        raise ValueError(f"unknown importer: {importer}")
    _validate_massachusetts_request(
        importer, request_payload_map.get("params") if request_payload_map.get("params") is not None else {}
    )
    _validate_registry_cms_source_params(importer, request_payload_map.get("params"))
    raw_params_by_name = request_payload_map.get("params")
    raw_params_by_name = raw_params_by_name if isinstance(raw_params_by_name, dict) else {}
    await mrf_acquisition.require_acquisition(dict(request_payload_map, importer=importer, params=raw_params_by_name))
    from process.provider_directory_serving_recovery import is_recovery_request

    is_recovery_request(importer, raw_params_by_name)
    if importer != "provider-directory-fhir" and any(
        name in raw_params_by_name
        for name in (
            "cms_npd_retained_operation",
            "cms_npd_retained_vector_sha256",
            "cms_npd_retained_receipt_sha256",
        )
    ):
        raise ValueError("cms_npd_retained_requires_provider_directory_importer")
    effective_params_by_name = (
        apply_provider_directory_refresh_preset(raw_params_by_name)
        if importer == "provider-directory-fhir"
        else raw_params_by_name
    )
    if importer == "provider-directory-fhir":
        is_retained_pagination_reset_allowed(effective_params_by_name)
    if importer == "npi" and any(
        bool(effective_params_by_name.get(parameter_name)) for parameter_name in ("test", "test_mode")
    ):
        raise ValueError("NPI test mode requires an isolated database")
    _reject_control_current_version_census(
        importer,
        effective_params_by_name,
    )
    _assert_ptg_rebuild_request_params(
        importer,
        effective_params_by_name,
    )
    _validate_provider_directory_profile_execution_params(
        importer,
        effective_params_by_name,
    )
    _validate_plan_pricing_prewarm_params(
        importer,
        effective_params_by_name,
    )
    _validate_plan_pricing_em_distance_params(
        importer,
        effective_params_by_name,
    )
    if importer == "ptg-provider-membership-projection":
        from api.ptg_membership_contract import validate_params

        validate_params(effective_params_by_name)
    if importer == "plan-pricing-code-projection":
        from api.plan_pricing_code_contract import validate_params

        validate_params(effective_params_by_name)
    validate_em_attribution_params(importer, effective_params_by_name)
    validated_hospital_params = await _validate_hospital_price_params(importer, effective_params_by_name)
    if validated_hospital_params is not None:
        effective_params_by_name = validated_hospital_params
    if importer == "provider-directory-fhir":
        validated_publication_candidate_from_params(effective_params_by_name)
        validate_uhc_official_file_admission(effective_params_by_name)
    normalized_params_by_name = (
        normalize_protected_rate_params(effective_params_by_name)
        if importer == "ptg"
        else dict(effective_params_by_name)
    )
    validated_collection_dispatch(importer, normalized_params_by_name)
    if importer == "ptg" and (
        protected_frozen_tuple_presence(normalized_params_by_name)
        or protected_singleton_direct_presence(normalized_params_by_name)
    ):
        protected_id = normalized_params_by_name["source_file_import_id"]
        if (
            str(request_payload_map.get("source_file_import_id") or "").strip() != protected_id
            or str(request_payload_map.get("import_id") or "").strip() != protected_id
        ):
            raise ValueError("protected outer and nested source_file_import_id and import_id must all match")
    request_payload_map = {
        **request_payload_map,
        "params": normalized_params_by_name,
    }
    if importer == "provider-directory-fhir":
        request_payload_map["retry_of_run_id"] = retained_pagination_retry_parent(request_payload_map)
    source_file_import_id = (
        source_file_import_id_from_payload(
            request_payload_map,
            required=False,
        )
        if importer == "ptg"
        else None
    )
    is_ptg_source_file_admission = source_file_import_id is not None
    if source_file_import_id is not None:
        request_payload_map = {
            **request_payload_map,
            "source_file_import_id": source_file_import_id,
            "import_id": source_file_import_id,
        }

    idempotency_key = str(request_payload_map.get("idempotency_key") or "").strip() or None
    run_id = str(request_payload_map.get("run_id") or "").strip() or _new_run_id()
    pricing_request_by_field = {
        **request_payload_map,
        "engine": ENGINE_NAME,
        "node_id": os.getenv("HLTHPRT_IMPORT_NODE_ID"),
        "importer": importer,
        "run_id": run_id,
        "triggered_by": _normalize_triggered_by(request_payload_map.get("triggered_by")),
        "idempotency_key": idempotency_key,
        "retry_of_run_id": str(request_payload_map.get("retry_of_run_id") or "").strip() or None,
    }
    await admit_pricing_request(pricing_request_by_field)
    factor_admission.require_factor_release(pricing_request_by_field)
    if (
        idempotency_key
        and importer not in {"provider-directory-fhir", "hospital-prices"}
        and not is_ptg_source_file_admission
    ):
        replayed_run = await _idempotent_import_run(importer, idempotency_key, params=normalized_params_by_name)
        if replayed_run:
            require_pricing_replay(replayed_run, pricing_request_by_field)
            pricing_admission.require_pricing_admission(replayed_run)
            _validate_massachusetts_request(importer, normalized_params_by_name, replayed_run)
            return await _import_replay_response(replayed_run, pricing_request_by_field)
    if (
        importer not in {"provider-directory-fhir", "hospital-prices"}
        and not is_ptg_source_file_admission
        and not _is_parallel_active_importer_run_allowed(
            importer,
            request_payload_map,
            idempotency_key,
        )
    ):
        active_importer = await find_earliest_active_run_by_importer(importer)
        if active_importer:
            pricing_admission.require_release_pricing_replay(active_importer, pricing_request_by_field)
            await recheck_collection_replay(normalized_params_by_name, active_importer)
            _validate_massachusetts_request(importer, normalized_params_by_name, active_importer)
            _validate_registry_cms_source_params(importer, normalized_params_by_name, active_importer)
            return await _import_replay_response(active_importer, pricing_request_by_field)

    now = utc_now()
    retry_of_run_id = str(request_payload_map.get("retry_of_run_id") or "").strip() or None
    param_views = _import_param_views(
        importer,
        request_payload_map.get("params") if isinstance(request_payload_map.get("params"), dict) else {},
        run_id=run_id,
    )
    import_id = request_payload_map.get("import_id")
    if importer == "openaddresses":
        import_id = (
            import_id
            or normalized_params_by_name.get("import_id")
            or normalized_params_by_name.get("stage_suffix")
            or run_id
        )
    import_run_values_by_name = {
        "run_id": run_id,
        "engine": ENGINE_NAME,
        "node_id": os.getenv("HLTHPRT_IMPORT_NODE_ID"),
        "importer": importer,
        "family": _importer_family(importer),
        "status": "queued",
        "phase_detail": "created",
        "params": param_views.persisted_by_name,
        "idempotency_key": idempotency_key,
        "triggered_by": _normalize_triggered_by(request_payload_map.get("triggered_by")),
        "schedule_id": request_payload_map.get("schedule_id"),
        "subscription_id": request_payload_map.get("subscription_id"),
        "source_file_import_id": request_payload_map.get("source_file_import_id"),
        "created_at": now,
        "heartbeat_at": now,
        "progress": {"unit": "run", "total": 1, "done": 0, "pct": 0, "message": "queued"},
        "metrics": {},
        "error": None,
        "snapshot_id": None,
        "import_id": import_id,
        "retry_of_run_id": retry_of_run_id,
    }
    if importer in {"places-zcta", "nucc", "code-sets"} or importer in PRICING_IMPORTERS:
        adapter = _SINGLE_JOB_ADAPTERS[importer]
        import_run_values_by_name["metrics"] = {
            "enqueue_adapter": "arq_single_job",
            "queue": adapter["queue"],
            "function": adapter["function"],
            "job_id": _enqueue_job_options(adapter, import_run_values_by_name)["_job_id"],
        }
        if importer in PRICING_IMPORTERS:
            import_run_values_by_name["metrics"][DELIVERY_FIELD] = initial_delivery(run_id)
    if (
        importer == "code-sets"
        and os.getenv("HLTHPRT_CODE_SETS_PUBLICATION_MODE", "native") == "legacy-mutable"
        and (db._transaction_binding() is not None or db._reader_binding() is not None)
    ):
        raise RuntimeError("CodeSets admission requires its own commit boundary")
    try:
        blocking_run = await _admit_import_row(
            importer,
            import_run_values_by_name,
            is_ptg_source_file_admission=is_ptg_source_file_admission,
        )
        if blocking_run:
            return await _import_replay_response(blocking_run, pricing_request_by_field)
    except IntegrityError:
        if idempotency_key:
            replayed_run = await _idempotent_import_run(
                importer,
                idempotency_key,
                params=normalized_params_by_name,
            )
            if replayed_run:
                require_pricing_replay(replayed_run, pricing_request_by_field)
                _validate_massachusetts_request(importer, normalized_params_by_name, replayed_run)
                if importer == "hospital-prices" and not _is_exact_hospital_price_replay(
                    import_run_values_by_name,
                    replayed_run,
                ):
                    raise ValueError("hospital-price idempotency key belongs to a different import request")
                pricing_admission.require_pricing_admission(replayed_run)
                return await _import_replay_response(replayed_run, pricing_request_by_field)
        raise
    if factor_admission.is_factor_build(importer, normalized_params_by_name):
        return await factor_admission.deliver_pending_factor_run(import_run_values_by_name), True
    if importer == "nucc":
        return await _enqueue_nucc_run(import_run_values_by_name, param_views.enqueue_by_name), True
    enqueue_result = await _enqueue_import_start(
        {
            **import_run_values_by_name,
            "params": param_views.enqueue_by_name,
        }
    )
    import_run_values_by_name.update(enqueue_result)
    public_run_by_name = await _persist_enqueue_result(run_id, importer, import_run_values_by_name)
    enqueue_status_event(public_run_by_name)
    _write_run_live_progress(public_run_by_name, publish_event=False)
    return public_run_by_name, True


async def _persist_enqueue_result(run_id: str, importer: str, run_values_by_name: dict[str, Any]) -> dict[str, Any]:
    """Preserve newer worker state when the enqueue producer acknowledges."""
    if importer != "nucc":
        return await _write_enqueue_result(run_id, importer, run_values_by_name)
    from api.nucc_source_control import require_unpublished_source, source_action

    async with source_action(run_id) as protected:
        if protected is None:
            return await _write_enqueue_result(run_id, importer, run_values_by_name)
        current, receipt = protected
        if receipt is None and current["status"] == "queued" and current["phase_detail"] == "created":
            require_unpublished_source(current)
            if all(current["progress"].get(key) is None for key in ("attempt_id", "attempt_started_at")):
                await _write_enqueue_result(run_id, importer, run_values_by_name)
    updated = await get_import_run(run_id)
    if updated is None:
        raise RuntimeError("NUCC Source run disappeared after enqueue acknowledgement")
    return updated


async def _write_enqueue_result(run_id, importer, run_values_by_name):
    if importer in PRICING_IMPORTERS:
        delivery_update = await db.execute(
            update(ImportRun)
            .where(
                ImportRun.run_id == run_id,
                ImportRun.importer == importer,
                cast(ImportRun.metrics, JSONB)[DELIVERY_FIELD] == literal(initial_delivery(run_id), type_=JSONB),
            )
            .values(**enqueue_ack_values(ImportRun, run_values_by_name))
            .returning(ImportRun)
        )
        acknowledged_run = delivery_update.scalar_one_or_none()
        if acknowledged_run is None:
            raise RuntimeError("pricing enqueue delivery identity changed")
        return normalize_run(acknowledged_run)
    statement = update(ImportRun).where(ImportRun.run_id == run_id)
    if importer in {"places-zcta", "nucc", "code-sets"}:
        statement = _where_no_places_handoff(
            statement.where(
                ImportRun.importer == importer,
                ImportRun.status == "queued",
                ImportRun.phase_detail == "created",
                ImportRun.finished_at.is_(None),
                ImportRun.progress["attempt_id"].as_string().is_(None),
                ImportRun.progress["attempt_started_at"].as_string().is_(None),
            )
        )
    if importer == "nucc":
        statement = statement.where(
            ImportRun.metrics["nucc_native_publication"].as_string().is_(None),
            or_(
                ImportRun.metrics["job_id"].as_string().is_(None),
                ImportRun.metrics["job_id"].as_string() == f"nucc_start_{run_id}",
            ),
        )
    updated = await db.execute(
        statement.values(
            status=run_values_by_name["status"],
            phase_detail=run_values_by_name["phase_detail"],
            heartbeat_at=run_values_by_name["heartbeat_at"],
            progress=run_values_by_name["progress"],
            metrics=run_values_by_name["metrics"],
            error=run_values_by_name["error"],
        )
    )
    if importer in {"places-zcta", "nucc", "code-sets"} and updated.rowcount != 1:
        latest = (await db.execute(select(ImportRun).where(ImportRun.run_id == run_id).limit(1))).scalar_one_or_none()
        if latest is None:
            raise RuntimeError(
                f"{'PLACES' if importer == 'places-zcta' else importer.upper()} run disappeared after enqueue acknowledgement"
            )
        return normalize_run(latest)
    return normalize_run(_serialize_run_timestamps(run_values_by_name))


def _enqueue_progress(message: str) -> dict[str, Any]:
    return {
        "unit": "run",
        "total": 1,
        "done": 0,
        "pct": 0,
        "message": message,
    }


def _invalid_enqueue_adapter_result(
    *,
    now: dt.datetime,
    params: dict[str, Any],
    error: ValueError,
) -> dict[str, Any]:
    return {
        "status": "failed",
        "phase_detail": "enqueue failed",
        "heartbeat_at": now,
        "progress": _enqueue_progress("enqueue failed"),
        "metrics": {
            "enqueue_adapter": "arq_single_job",
            **_ptg_lane_metrics(params),
        },
        "error": {
            "code": "invalid_enqueue_adapter",
            "message": str(error),
        },
    }


def _pending_enqueue_adapter_result(
    now: dt.datetime,
) -> dict[str, Any]:
    return {
        "status": "queued",
        "phase_detail": "created; enqueue adapter pending",
        "heartbeat_at": now,
        "progress": _enqueue_progress("queued; enqueue adapter pending"),
        "metrics": {"enqueue_adapter": "pending"},
        "error": None,
    }


def _failed_enqueue_result(
    *,
    importer: str,
    params: dict[str, Any],
    adapter: dict[str, Any],
    error: Exception,
) -> dict[str, Any]:
    return {
        "status": "failed",
        "phase_detail": "enqueue failed",
        "heartbeat_at": utc_now(),
        "progress": _enqueue_progress("enqueue failed"),
        "metrics": {
            "enqueue_adapter": "arq_single_job",
            "queue": adapter["queue"],
            "function": adapter["function"],
            **_ptg_lane_metrics(params),
        },
        "error": {
            "code": "enqueue_failed",
            "message": _safe_enqueue_error_message(
                importer,
                params,
                error,
            ),
        },
    }


def _successful_enqueue_result(
    *,
    params: dict[str, Any],
    adapter: dict[str, Any],
    job_id: str | None,
) -> dict[str, Any]:
    return {
        "status": "queued",
        "phase_detail": "enqueued",
        "heartbeat_at": utc_now(),
        "progress": _enqueue_progress("queued"),
        "metrics": {
            "enqueue_adapter": "arq_single_job",
            "queue": adapter["queue"],
            "function": adapter["function"],
            "job_id": job_id,
            **_ptg_lane_metrics(params),
        },
        "error": None,
    }


def _enqueue_job_options(
    adapter: dict[str, Any],
    import_run_values_by_name: dict[str, Any],
) -> dict[str, str]:
    options_by_name = {"_queue_name": str(adapter["queue"])}
    if adapter.get("job_prefix"):
        options_by_name["_job_id"] = f"{adapter['job_prefix']}_{import_run_values_by_name['run_id']}"
    return options_by_name


async def _enqueue_import_start(
    import_run_values_by_name: dict[str, Any],
) -> dict[str, Any]:
    """Enqueue one importer start job and return its run-state update."""

    if import_run_values_by_name.get("importer") == "nucc":
        from api.nucc_source_control import require_unpublished_source, source_action

        async with source_action(import_run_values_by_name.get("run_id")) as protected:
            if protected is not None:
                current, receipt = protected
                if receipt is not None or current["status"] in TERMINAL_STATUSES:
                    return current
                require_unpublished_source(current)
                if current["status"] != "queued" or current["phase_detail"] != "created":
                    return current
                if any(current["progress"].get(key) is not None for key in ("attempt_id", "attempt_started_at")):
                    return current
                import_run_values_by_name = {**current, "family": _importer_family("nucc")}
            return await _enqueue_selected_import(import_run_values_by_name)
    return await _enqueue_selected_import(import_run_values_by_name)


async def _enqueue_selected_import(import_run_values_by_name):
    importer = str(import_run_values_by_name.get("importer") or "")
    now = utc_now()
    raw_params = import_run_values_by_name.get("params")
    params = raw_params if isinstance(raw_params, dict) else {}
    try:
        adapter = _adapter_for_import_row(import_run_values_by_name)
    except ValueError as exc:
        return _invalid_enqueue_adapter_result(
            now=now,
            params=params,
            error=exc,
        )
    if adapter is None:
        return _pending_enqueue_adapter_result(now)

    job_payload = _adapter_payload(adapter, import_run_values_by_name, params)
    enqueue_options_by_name = _enqueue_job_options(adapter, import_run_values_by_name)
    try:
        redis = await create_pool(
            build_redis_settings(),
            job_serializer=serialize_job,
            job_deserializer=deserialize_job,
        )
        job = await redis.enqueue_job(
            adapter["function"],
            job_payload,
            **enqueue_options_by_name,
        )
    except Exception as exc:
        return _failed_enqueue_result(
            importer=importer,
            params=params,
            adapter=adapter,
            error=exc,
        )
    job_id = _safe_enqueued_job_id(
        importer,
        params,
        job,
        requested_job_id=enqueue_options_by_name.get("_job_id"),
    )
    return _successful_enqueue_result(
        params=params,
        adapter=adapter,
        job_id=job_id,
    )


def _adapter_for_import_row(row: dict[str, Any]) -> dict[str, Any] | None:
    importer = str(row.get("importer") or "")
    adapter = _SINGLE_JOB_ADAPTERS.get(importer)
    _validate_registry_cms_source_params(importer, row.get("params"))
    if adapter is None or importer != "ptg":
        return adapter
    params = row.get("params") if isinstance(row.get("params"), dict) else {}
    queue = str(params.get("_expected_queue") or "").strip()
    if not queue:
        return adapter
    if queue not in _PTG_CONTROL_QUEUES:
        raise ValueError(f"unsupported PTG queue: {queue}")
    return {**adapter, "queue": queue}


def _ptg_lane_metrics(params: dict[str, Any]) -> dict[str, Any]:
    queue = str(params.get("_expected_queue") or "").strip()
    worker_class = str(params.get("_expected_worker_class") or "").strip()
    resource_class = str(params.get("resource_class") or params.get("_resource_class") or "").strip()
    return {
        key: value
        for key, value in {
            "queue": queue,
            "worker_class": worker_class,
            "resource_class": resource_class,
        }.items()
        if value
    }


def _safe_enqueue_error_message(
    importer: str,
    params_by_name: dict[str, Any],
    exc: Exception,
) -> str:
    """Keep ephemeral importer parameters out of persisted enqueue errors."""

    ephemeral_param_names = _EPHEMERAL_PARAM_NAMES_BY_IMPORTER.get(
        importer,
        frozenset(),
    )
    if any(name in params_by_name for name in ephemeral_param_names):
        return "import job enqueue failed"
    return str(exc)


def _safe_enqueued_job_id(
    importer: str,
    params_by_name: dict[str, Any],
    job: Any,
    *,
    requested_job_id: Any,
) -> str:
    """Avoid reflecting an ephemeral payload through a job representation."""

    ephemeral_param_names = _EPHEMERAL_PARAM_NAMES_BY_IMPORTER.get(
        importer,
        frozenset(),
    )
    if any(name in params_by_name for name in ephemeral_param_names):
        return str(requested_job_id or "")
    explicit_job_id = getattr(job, "job_id", None)
    if (
        importer in {"nucc", "code-sets"} or factor_admission.is_factor_build(importer, params_by_name)
    ) and requested_job_id:
        if job is not None and explicit_job_id != requested_job_id:
            raise RuntimeError(f"{importer.upper()} enqueue acknowledgement identity changed")
        return str(requested_job_id)
    if explicit_job_id:
        return str(explicit_job_id)
    return str(job or "")


_TASK_LINEAGE_FIELDS_BY_IMPORTER = {
    "mrf-source-discovery": ("retry_of_run_id",),
    "provider-directory-fhir": ("retry_of_run_id",),
}


def _adapter_payload(
    adapter: dict[str, Any],
    import_run_values_by_name: dict[str, Any],
    params: dict[str, Any],
) -> dict[str, Any]:
    """Build the ARQ payload for one normalized import-run row."""

    test_mode = bool(params.get("test_mode", params.get("test", False)))
    payload_kind = adapter["payload"]
    if payload_kind == "test_mode":
        return _test_mode_adapter_payload(
            import_run_values_by_name,
            params,
            test_mode=test_mode,
        )
    if payload_kind in {"control_wrapped", "control_wrapped_kwargs"}:
        return _control_wrapped_adapter_payload(
            adapter,
            import_run_values_by_name,
            params,
            test_mode=test_mode,
        )
    if payload_kind == "run_import":
        return _run_import_adapter_payload(
            import_run_values_by_name,
            params,
            test_mode=test_mode,
        )
    if payload_kind == "ptg_control":
        return {
            "run_id": import_run_values_by_name["run_id"],
            "source_file_import_id": import_run_values_by_name.get("source_file_import_id"),
            "import_id": import_run_values_by_name.get("import_id"),
            "params": dict(params),
        }
    return dict(params)


def _test_mode_adapter_payload(
    import_run_values_by_name: dict[str, Any],
    params: dict[str, Any],
    *,
    test_mode: bool,
) -> dict[str, Any]:
    """Build a legacy test-mode payload with optional MRF chunk controls."""

    job_payload_map = {
        "test_mode": test_mode,
        "run_id": import_run_values_by_name["run_id"],
    }
    for key in (
        "mrf_file_chunking",
        "mrf_chunk_target_bytes",
        "mrf_chunk_target_mb",
        "mrf_chunk_min_bytes",
        "mrf_chunk_min_mb",
    ):
        if key in params:
            job_payload_map[key] = params[key]
    return job_payload_map


def _control_wrapped_adapter_payload(
    adapter: dict[str, Any],
    import_run_values_by_name: dict[str, Any],
    params: dict[str, Any],
    *,
    test_mode: bool,
) -> dict[str, Any]:
    """Keep recovery requests closed and ordinary acquisition retry lineage intact."""

    importer = str(import_run_values_by_name.get("importer") or "")
    is_recovery_task = False
    if importer == "provider-directory-fhir":
        from process.provider_directory_serving_recovery import is_recovery_request

        is_recovery_task = is_recovery_request(importer, params)
    task_payload_map = {"test_mode": test_mode, **params}
    if is_recovery_task or importer in {
        "registry-publication-worker",
        "registry-cms-source-worker",
        "registry-ptg-source-worker",
        "registry-aca-source-worker",
        "registry-source-check",
        "registry-fhir-catalog-sync",
    }:
        task_payload_map = dict(params)
    if import_run_values_by_name.get("importer") == "openaddresses":
        task_payload_map["control_import_id"] = (
            import_run_values_by_name.get("import_id")
            or task_payload_map.get("import_id")
            or task_payload_map.get("stage_suffix")
            or import_run_values_by_name["run_id"]
        )
    task_lineage_fields = () if is_recovery_task else _TASK_LINEAGE_FIELDS_BY_IMPORTER.get(importer, ())
    for field in task_lineage_fields:
        if import_run_values_by_name.get(field):
            task_payload_map[field] = import_run_values_by_name[field]
    return {
        "run_id": import_run_values_by_name["run_id"],
        "importer": import_run_values_by_name.get("importer"),
        "family": import_run_values_by_name.get("family"),
        "target_module": adapter["target_module"],
        "target_function": adapter["target_function"],
        "call_style": ("kwargs" if adapter["payload"] == "control_wrapped_kwargs" else "ctx_task"),
        "run_shutdown": bool(adapter.get("run_shutdown")),
        "task": task_payload_map,
    }


def _run_import_adapter_payload(
    import_run_values_by_name: dict[str, Any],
    params: dict[str, Any],
    *,
    test_mode: bool,
) -> dict[str, Any]:
    """Build an importer payload with optional artifact bounds."""

    job_payload_map = {
        "run_id": import_run_values_by_name["run_id"],
        "import_id": params.get("import_id") or import_run_values_by_name.get("import_id"),
        "test_mode": test_mode,
    }
    for key in ("artifacts", "source_urls", "max_records", "max_files"):
        if key in params:
            job_payload_map[key] = params[key]
    return job_payload_map


def _is_queued_arq_cancel(
    current_run: dict[str, Any],
    run_metrics_by_name: dict[str, Any],
) -> bool:
    """Preserve queued cancellation provenance across retries."""

    if run_metrics_by_name.get("enqueue_adapter") != "arq_single_job":
        return False
    if current_run.get("status") == "queued":
        return True
    prior_signal_by_name = run_metrics_by_name.get("cancel_signal")
    return (
        current_run.get("status") == "canceling"
        and isinstance(prior_signal_by_name, dict)
        and "cancel_flag" in prior_signal_by_name
    )


async def request_cancel(run_id: str) -> dict[str, Any] | None:
    """Mark an active run for cancellation and signal its worker."""

    if is_protected_places_publication_enabled():
        importer = (await db.execute(select(ImportRun.importer).where(ImportRun.run_id == run_id))).scalar_one_or_none()
        if importer == "places-zcta":
            return await _request_protected_places_cancel(run_id)

    with failed_worker_arq.capture_durable_pod_uids() as observed_pod_uids_by_run:
        current = await get_import_run(run_id)
    if not current:
        return None
    from api.plan_pricing_projection_cancel import is_active_factor_run, request_factor_cancel

    if is_active_factor_run(current):
        return await request_factor_cancel(current)
    if current.get("importer") == "nucc":
        return await _request_nucc_cancel(run_id)
    if (
        current.get("importer") == "places-zcta"
        and isinstance(current.get("metrics"), dict)
        and current["metrics"].get("places_handoff") is not None
    ):
        return await _request_protected_places_cancel(run_id)
    if has_catalog_handoff(current):
        return await request_catalog_stop(run_id, current)
    if _has_source_profile_handoff(current):
        return await _request_source_profile_cancel(run_id)
    return await _request_worker_cancel(current, pod_uid=observed_pod_uids_by_run.get(run_id))


def _has_source_profile_handoff(run):
    """Only the six managed source producers own this handoff field."""
    return (
        run.get("importer") in _SOURCE_PROFILE_IMPORTERS_BY_MODULE.values()
        and isinstance(run.get("metrics"), dict)
        and run["metrics"].get("source_profile_handoff") is not None
    )


async def _request_source_profile_cancel(run_id):
    """Fence Publisher-owned finalization without overwriting its durable handoff."""
    from process import source_profile_result_archive as archive

    async with asyncio.timeout(8), db.transaction() as session:
        control_run = await db.first(select(ImportRun.__table__).where(ImportRun.run_id == run_id).with_for_update())
        if control_run is None:
            return None
        current_by_field = dict(control_run._mapping)
        if current_by_field["status"] in TERMINAL_STATUSES:
            return normalize_run(current_by_field)
        if archive.is_native_published_attempt(current_by_field):
            await archive.require_native_maintenance(session, current_by_field)
            return normalize_run(current_by_field)
        await _mark_source_profile_cancel(session, current_by_field)
    updated = await get_import_run(run_id)
    if updated is not None:
        _write_run_live_progress(updated, publish_event=False)
        enqueue_status_event(updated)
    return updated


async def _mark_source_profile_cancel(session, current_by_field):
    from process import source_profile_result_archive as archive

    handoff = archive.validate_native_handoff((current_by_field["metrics"] or {}).get("source_profile_handoff"))
    attempt_by_field = current_by_field["progress"] or {}
    if (
        current_by_field["status"] not in {"finalizing", "canceling"}
        or current_by_field["importer"] != handoff["importer_id"]
        or current_by_field["engine"] != "healthcare-mrf-api"
        or current_by_field["node_id"] != handoff["node_id"]
        or current_by_field["run_id"] != handoff["run_id"]
        or any(attempt_by_field.get(key) != handoff[key] for key in ("attempt_id", "attempt_started_at"))
    ):
        raise RuntimeError("source profile cancellation attempt changed")
    await db.execute(
        update(ImportRun)
        .where(ImportRun.run_id == current_by_field["run_id"])
        .values(
            status="canceling",
            phase_detail="source profile publication cancellation requested",
            heartbeat_at=utc_now(),
        )
    )


async def _request_worker_cancel(current: dict[str, Any], *, cancel_signal=None, publish=True, pod_uid=None):
    """Apply the ordinary worker cancellation path to the selected run."""
    run_id = current["run_id"]
    if str(current.get("importer") or "") == "ptg":
        await require_not_wave_owned_run(db, run_id)
    if current.get("status") in TERMINAL_STATUSES:
        return current
    run_metrics_by_name = dict(current["metrics"]) if isinstance(current.get("metrics"), dict) else {}
    current_progress = failed_worker_arq.progress_with_preserved_pod_uid(current.get("progress"), pod_uid)
    is_queued_code_sets = is_queued_code_sets_cancel(current)
    is_queued_arq = _is_queued_arq_cancel(current, run_metrics_by_name) or (
        is_queued_code_sets and run_metrics_by_name.get("enqueue_adapter") == "arq_single_job"
    )
    if (
        current.get("status") != "queued"
        and not is_queued_arq
        and not is_queued_code_sets
        and not _supports_active_cancel(str(current.get("importer") or ""))
    ):
        raise ValueError(f"importer does not support canceling active runs: {current.get('importer')}")
    now = utc_now()
    persisted_run_by_name = current
    if is_queued_code_sets:
        if not await is_queued_code_sets_cancel_reserved(db, current, now):
            return await get_import_run(run_id)
        persisted_run_by_name = {**current, "status": "canceling"}
    is_pending_adapter = (current.get("status") == "queued" or is_queued_code_sets) and (
        run_metrics_by_name.get("enqueue_adapter") == "pending"
    )
    worker_cancel_signal_map = (
        cancel_signal
        if cancel_signal is not None
        else await _cancel_signal_for_run(
            current,
            run_id=run_id,
            is_pending_adapter=is_pending_adapter,
            is_queued_arq=is_queued_arq,
        )
    )
    run_metrics_by_name["cancel_signal"] = worker_cancel_signal_map
    canceled_before_start = is_pending_adapter or (
        is_queued_arq and _is_queued_arq_cancel_completed(worker_cancel_signal_map)
    )
    has_terminalized_active_worker = _has_terminalized_active_worker_cancel_signal(worker_cancel_signal_map) and (
        not is_queued_arq or canceled_before_start
    )
    cancel_state_by_name = _cancel_state_by_name(
        canceled_before_start=canceled_before_start,
        has_terminalized_active_worker=has_terminalized_active_worker,
        current_progress=current_progress,
    )
    return await _persist_cancel_request(
        run_id,
        current_run=persisted_run_by_name,
        requested_at=now,
        cancel_state_by_name=cancel_state_by_name,
        run_metrics_by_name=run_metrics_by_name,
        publish=publish,
    )


async def _request_protected_places_cancel(run_id: str) -> dict[str, Any] | None:
    """Fence the exact PLACES attempt in PostgreSQL before any worker signal."""
    async with db.transaction():
        current = await _lock_places_cancel_run(run_id)
        if current is None:
            return None
        if current["status"] in TERMINAL_STATUSES:
            return normalize_run(current)
        attempt, handoff = _places_cancel_attempt(current)
        await _fence_places_cancel(current, attempt)
    if handoff is not None:
        updated = await get_import_run(run_id)
        if updated is not None:
            _write_run_live_progress(updated, publish_event=False)
            enqueue_status_event(updated)
        return updated
    signal, canceled_before_start, terminalized_worker = await _signal_places_cancel(current)
    await _record_places_cancel_signal(run_id, attempt, signal, canceled_before_start, terminalized_worker)
    updated = await get_import_run(run_id)
    if updated is not None and updated["status"] in {"canceling", "canceled"}:
        _write_run_live_progress(updated, publish_event=False)
        enqueue_status_event(updated)
    return updated


async def _lock_places_cancel_run(run_id):
    """Read the native run while holding its transaction-owned row lock."""
    run_row = (
        await db.execute(select(ImportRun.__table__).where(ImportRun.run_id == run_id).with_for_update())
    ).first()
    return _raw_connection_run(run_row) if run_row is not None else None


def _places_cancel_attempt(current):
    """Require a complete attempt and matching handoff before cancellation."""
    run_id = current["run_id"]
    if current["importer"] != "places-zcta":
        raise RuntimeError("PLACES cancellation owner changed")
    if current["status"] not in ACTIVE_STATUSES:
        raise RuntimeError("PLACES cancellation requires an active run")
    progress = current.get("progress") if isinstance(current.get("progress"), dict) else {}
    metrics = current.get("metrics") if isinstance(current.get("metrics"), dict) else {}
    attempt = _cancel_attempt_pair(progress)
    handoff = metrics.get("places_handoff")
    if current["status"] in {"running", "finalizing"} and attempt is None:
        raise RuntimeError("PLACES cancellation requires an exact active attempt")
    if attempt is None and (progress.get("attempt_id") is not None or progress.get("attempt_started_at") is not None):
        raise RuntimeError("PLACES cancellation has an incomplete attempt identity")
    if attempt is not None and re.fullmatch(re.escape(run_id) + r":[0-9a-f]{32}", attempt[0]) is None:
        raise RuntimeError("PLACES cancellation attempt identity is invalid")
    if handoff is not None and (
        not isinstance(handoff, dict)
        or current["status"] not in {"finalizing", "canceling"}
        or attempt is None
        or handoff.get("format") != HANDOFF_FORMAT
        or handoff.get("run_id") != run_id
        or (handoff.get("attempt_id"), handoff.get("attempt_started_at")) != attempt
    ):
        raise RuntimeError("PLACES cancellation handoff identity differs")
    if current["status"] == "finalizing" and handoff is None:
        raise RuntimeError("PLACES finalizing run has no protected handoff")
    return attempt, handoff


async def _fence_places_cancel(current, attempt):
    """Persist cancellation on the exact locked attempt before worker signals."""
    progress = current.get("progress") if isinstance(current.get("progress"), dict) else {}
    statement = (
        update(ImportRun)
        .where(ImportRun.run_id == current["run_id"], ImportRun.importer == "places-zcta")
        .where(ImportRun.status == current["status"])
        .values(
            status="canceling",
            phase_detail="cancel requested",
            heartbeat_at=utc_now(),
            finished_at=None,
            progress=_cancel_progress_by_name(canceled_now=False, current_progress=progress),
        )
    )
    if attempt is not None:
        statement = statement.where(
            ImportRun.progress["attempt_id"].as_string() == attempt[0],
            ImportRun.progress["attempt_started_at"].as_string() == attempt[1],
        )
    elif current["status"] in {"queued", "starting", "canceling"}:
        statement = statement.where(
            ImportRun.progress["attempt_id"].as_string().is_(None),
            ImportRun.progress["attempt_started_at"].as_string().is_(None),
        )
    if await db.status(statement) != 1:
        raise RuntimeError("PLACES cancellation attempt changed")


async def _signal_places_cancel(current):
    """Signal a durably fenced attempt and classify its worker outcome."""
    metrics = current.get("metrics") if isinstance(current.get("metrics"), dict) else {}
    is_queued_arq = _is_queued_arq_cancel(current, metrics)
    is_pending_adapter = current["status"] == "queued" and metrics.get("enqueue_adapter") == "pending"
    signal = await _cancel_signal_for_run(
        current,
        run_id=current["run_id"],
        is_pending_adapter=is_pending_adapter,
        is_queued_arq=is_queued_arq,
    )
    canceled_before_start = is_pending_adapter or (is_queued_arq and _is_queued_arq_cancel_completed(signal))
    terminalized_worker = _has_terminalized_active_worker_cancel_signal(signal) and (
        not is_queued_arq or canceled_before_start
    )
    return signal, canceled_before_start, terminalized_worker


async def _record_places_cancel_signal(run_id, attempt, signal, canceled_before_start, terminalized_worker):
    """Persist the signal only while the original attempt remains canceling."""
    async with db.transaction():
        latest = await _lock_places_cancel_run(run_id)
        latest_progress = (
            latest.get("progress") if latest is not None and isinstance(latest.get("progress"), dict) else {}
        )
        latest_metrics = latest.get("metrics") if latest is not None and isinstance(latest.get("metrics"), dict) else {}
        if (
            latest is not None
            and latest["status"] == "canceling"
            and latest["importer"] == "places-zcta"
            and _cancel_attempt_pair(latest_progress) == attempt
            and latest_metrics.get("places_handoff") is None
        ):
            state = _cancel_state_by_name(
                canceled_before_start=canceled_before_start,
                has_terminalized_active_worker=terminalized_worker,
                current_progress=latest_progress,
            )
            signal_metrics_by_name = {**latest_metrics, "cancel_signal": signal}
            signal_at = utc_now()
            if (
                await db.status(
                    update(ImportRun)
                    .where(ImportRun.run_id == run_id, ImportRun.status == "canceling")
                    .values(
                        status=state["status"],
                        phase_detail=state["phase_detail"],
                        heartbeat_at=signal_at,
                        finished_at=signal_at if state["canceled_now"] else None,
                        progress=state["progress"],
                        metrics=signal_metrics_by_name,
                    )
                )
                != 1
            ):
                raise RuntimeError("PLACES cancellation changed after worker signal")


async def _persist_cancel_request(
    run_id: str,
    *,
    current_run: dict[str, Any],
    requested_at: dt.datetime,
    cancel_state_by_name: dict[str, Any],
    run_metrics_by_name: dict[str, Any],
    publish: bool = True,
) -> dict[str, Any] | None:
    """Persist cancellation state and publish its live control event."""

    cancel_progress_by_name = cancel_state_by_name["progress"]
    canceled_now = bool(cancel_state_by_name["canceled_now"])
    cancel_update = _where_no_profile_handoff(
        update(ImportRun)
        .where(ImportRun.run_id == run_id, ImportRun.status.not_in(TERMINAL_STATUSES))
        .values(
            status=cancel_state_by_name["status"],
            phase_detail=cancel_state_by_name["phase_detail"],
            heartbeat_at=requested_at,
            finished_at=(requested_at if canceled_now else current_run.get("finished_at")),
            progress=cancel_progress_by_name,
            metrics=preserve_delivery(ImportRun, run_metrics_by_name),
        )
    )
    cancel_update = cancel_attempt_statement(cancel_update, current_run, cancel_progress_by_name)
    update_result = await db.execute(cancel_update)
    updated = await get_import_run(run_id)
    if getattr(update_result, "rowcount", 1) == 0:
        if updated is not None and updated["status"] not in TERMINAL_STATUSES:
            if has_catalog_handoff(updated):
                return await request_catalog_stop(run_id, updated)
            if _has_source_profile_handoff(updated):
                return await _request_source_profile_cancel(run_id)
        return updated
    if updated and publish:
        public_cancel_progress = failed_worker_arq.scrub_public_progress(cancel_progress_by_name)
        _write_run_live_progress({**updated, "progress": public_cancel_progress}, publish_event=False)
        enqueue_status_event({**updated, "progress": public_cancel_progress, "metrics": run_metrics_by_name})
    return updated


async def _cancel_signal_for_run(
    current_run: dict[str, Any],
    *,
    run_id: str,
    is_pending_adapter: bool,
    is_queued_arq: bool,
    nucc_redis_timeout: float | None = None,
) -> dict[str, Any]:
    """Signal queued or active work through its configured control path."""

    if is_pending_adapter:
        return {"redis": False, "pending_adapter": True}
    async with asyncio.timeout(nucc_redis_timeout):
        cancel_flag_by_name = await _set_cancel_flag(run_id)
        queued_signal_by_name = await _remove_queued_job(current_run)
    kubernetes_signal_by_name = await _delete_active_worker_jobs(current_run)
    if is_queued_arq:
        if queued_signal_by_name.get("payload_absent"):
            queued_signal_by_name["worker_stopped"] = await _is_canceled_worker_stopped(current_run)
        queued_signal_by_name["cancel_flag"] = cancel_flag_by_name
        queued_signal_by_name["kubernetes"] = kubernetes_signal_by_name
        return queued_signal_by_name
    if needs_active_worker_stop_proof(kubernetes_signal_by_name):
        kubernetes_signal_by_name = {
            **kubernetes_signal_by_name,
            "worker_stopped": await _is_canceled_worker_stopped(current_run),
        }
    return {
        **cancel_flag_by_name,
        "arq_cleanup": queued_signal_by_name,
        "kubernetes": kubernetes_signal_by_name,
    }


async def _is_canceled_worker_stopped(run: dict[str, Any]) -> bool:
    """Require fresh Job and Pod stop proof after asynchronous worker deletion."""
    try:
        payload = (
            _active_worker_cancel_payload(run)
            if run.get("importer") == "code-sets"
            else _reconciliation_worker_payload(run)
        )
        presence = await asyncio.to_thread(exact_worker_presence, payload)
    except Exception:
        return False
    return presence.get("enabled") is True and presence.get("stopped") is True


def _has_terminalized_active_worker_cancel_signal(cancel_signal: dict[str, Any]) -> bool:
    return has_terminalized_active_worker_cancel_signal(cancel_signal)


def _is_queued_arq_cancel_completed(cancel_signal: dict[str, Any]) -> bool:
    """Return whether queued work was removed or its launched worker was fenced."""

    if cancel_signal.get("identity_mismatch") or cancel_signal.get("identity_unavailable"):
        return False
    if cancel_signal.get("payload_absent"):
        cancel_flag = cancel_signal.get("cancel_flag")
        return (
            isinstance(cancel_flag, dict)
            and cancel_flag.get("redis") is True
            and cancel_signal.get("worker_stopped") is True
        )
    if cancel_signal.get("removed"):
        return True
    if _has_terminalized_active_worker_cancel_signal(cancel_signal):
        return True
    kubernetes = cancel_signal.get("kubernetes")
    if not isinstance(kubernetes, dict) or not kubernetes.get("enabled"):
        return False
    if kubernetes.get("error") or kubernetes.get("errors"):
        return False
    cancel_flag = cancel_signal.get("cancel_flag")
    if not isinstance(cancel_flag, dict) or not cancel_flag.get("redis"):
        return False
    items = kubernetes.get("items")
    return isinstance(items, list) and not items


def _write_run_live_progress(run: dict[str, Any], *, publish_event: bool) -> None:
    progress = run.get("progress") if isinstance(run.get("progress"), dict) else {}
    payload = dict(progress)
    payload.update(
        run_id=run.get("run_id"),
        importer=run.get("importer"),
        status=run.get("status"),
        started_at=run.get("started_at"),
        finished_at=run.get("finished_at"),
        publish_event=publish_event,
    )
    payload.setdefault("phase", run.get("phase_detail"))
    payload.setdefault("message", run.get("phase_detail"))
    enqueue_live_progress(**payload)


async def _set_cancel_flag(run_id: str) -> dict[str, Any]:
    try:
        redis = await create_pool(
            build_redis_settings(),
            job_serializer=serialize_job,
            job_deserializer=deserialize_job,
        )
        await redis.set(f"cancel:{run_id}", "1", ex=CANCEL_FLAG_TTL_SECONDS)
        return {"redis": True, "key": f"cancel:{run_id}", "ttl_seconds": CANCEL_FLAG_TTL_SECONDS}
    except Exception as exc:
        return {"redis": False, "error": str(exc)}


async def _delete_active_worker_jobs(run: dict[str, Any]) -> dict[str, Any]:
    payload = _active_worker_cancel_payload(run)
    try:
        from api.control_workers import delete_kubernetes_worker_jobs

        return await asyncio.to_thread(delete_kubernetes_worker_jobs, payload)
    except Exception as exc:
        return {"enabled": False, "deleted": 0, "error": str(exc)}


def _active_worker_cancel_payload(run: dict[str, Any]) -> dict[str, Any]:
    params = run.get("params") if isinstance(run.get("params"), dict) else {}
    metrics = run.get("metrics") if isinstance(run.get("metrics"), dict) else {}
    payload = {
        "run_id": run.get("run_id"),
        "importer": run.get("importer"),
        "status": run.get("status"),
        "import_id": run.get("import_id") or params.get("import_id"),
        "queue": metrics.get("queue") or params.get("_expected_queue"),
        "worker_class": metrics.get("worker_class") or params.get("_expected_worker_class"),
        "resource_class": params.get("resource_class") or params.get("_resource_class"),
    }
    return {key: value for key, value in payload.items() if value not in (None, "")}


def _supports_active_cancel(importer: str) -> bool:
    return importer in _CANCELABLE_IMPORTERS


def _arq_cleanup_identity(
    run: dict[str, Any],
) -> tuple[str, str, dict[str, Any], str, str]:
    """Resolve one run's adapter-bound queue and exact ARQ job ID."""

    run_id = str(run.get("run_id") or "").strip()
    importer = str(run.get("importer") or "").strip()
    adapter = _adapter_for_import_row(run)
    if not run_id or not importer or not adapter:
        raise ValueError("missing queue or job_id")
    queue = str(adapter["queue"])
    metrics_by_name = run.get("metrics") if isinstance(run.get("metrics"), dict) else {}
    job_id = str(metrics_by_name.get("job_id") or "").strip()
    if not job_id and adapter.get("job_prefix"):
        job_id = _enqueue_job_options(adapter, {"run_id": run_id})["_job_id"]
    if not job_id:
        raise ValueError("missing exact ARQ job ID")
    return run_id, importer, adapter, queue, job_id


def _is_arq_job_owned_by_run(
    raw_job_bytes: Any,
    *,
    adapter: dict[str, Any],
    run_id: str,
    importer: str,
) -> bool:
    """Validate the stored ARQ function and immutable run ownership."""

    try:
        job_definition = arq_deserialize_job(
            raw_job_bytes,
            deserializer=deserialize_job,
        )
        if not isinstance(job_definition.args, (list, tuple)) or len(job_definition.args) != 1:
            return False
        job_payload_by_name = job_definition.args[0]
        return (
            job_definition.function == adapter["function"]
            and job_definition.kwargs == {}
            and isinstance(job_payload_by_name, dict)
            and job_payload_by_name.get("run_id") == run_id
            and ("importer" not in job_payload_by_name or job_payload_by_name.get("importer") == importer)
        )
    except Exception:
        return False


def _arq_cleanup_refusal(
    queue: str,
    job_id: str,
    code: str,
    reason: str,
) -> dict[str, Any]:
    return {
        "redis": True,
        "queue": queue,
        "job_id": job_id,
        "removed": False,
        code: True,
        "reason": reason,
    }


def _arq_cleanup_outcome(
    queue: str,
    job_id: str,
    transaction_results: list[Any],
) -> dict[str, Any]:
    removed_count = int(transaction_results[0] or 0)
    deleted_key_count = int(transaction_results[1] or 0)
    return {
        "redis": True,
        "queue": queue,
        "job_id": job_id,
        "removed": removed_count > 0,
        "deleted_job_key": deleted_key_count > 0,
        "deleted_keys": deleted_key_count,
    }


async def _remove_queued_job(run: dict[str, Any]) -> dict[str, Any]:
    """Atomically remove exact ARQ state after validating run ownership."""

    try:
        run_id, importer, adapter, queue, job_id = _arq_cleanup_identity(run)
    except ValueError as exc:
        return {"redis": False, "removed": False, "identity_unavailable": True, "reason": str(exc)}
    job_key = f"arq:job:{job_id}"
    redis_pool: Any = None
    try:
        redis_pool = await create_pool(
            build_redis_settings(),
            job_serializer=serialize_job,
            job_deserializer=deserialize_job,
        )
        async with redis_pool.pipeline(transaction=True) as pipe:
            await pipe.watch(job_key)
            raw_job_bytes = await pipe.get(job_key)
            if raw_job_bytes is None:
                return await _reconcile_cancel_queue_residue(pipe, run, queue, job_id)
            if not _is_arq_job_owned_by_run(
                raw_job_bytes,
                adapter=adapter,
                run_id=run_id,
                importer=importer,
            ):
                return _arq_cleanup_refusal(
                    queue,
                    job_id,
                    "identity_mismatch",
                    "ARQ job payload does not match import run",
                )
            pipe.multi()
            pipe.zrem(queue, job_id)
            pipe.delete(job_key, f"arq:retry:{job_id}", f"arq:in-progress:{job_id}", f"arq:result:{job_id}")
            transaction_results = await pipe.execute()
        return _arq_cleanup_outcome(queue, job_id, transaction_results)
    except WatchError:
        return {
            "redis": False,
            "queue": queue,
            "job_id": job_id,
            "removed": False,
            "identity_unavailable": True,
            "reason": "ARQ job changed during cleanup",
        }
    except Exception as exc:
        return {
            "redis": False,
            "removed": False,
            "identity_unavailable": True,
            "error": str(exc),
            "queue": queue,
            "job_id": job_id,
        }
    finally:
        await failed_worker_arq.close_redis_pool(redis_pool)


async def _reconcile_cancel_queue_residue(
    pipe: Any,
    run: dict[str, Any],
    queue: str,
    job_id: str,
) -> dict[str, Any]:
    """Remove inert queue residue only when the durable run proves its identity."""
    metrics = run.get("metrics") if isinstance(run.get("metrics"), dict) else {}
    refusal = _arq_cleanup_refusal(queue, job_id, "identity_unavailable", "ARQ job payload is unavailable")
    try:
        if run.get("importer") == "code-sets":
            if not await has_committed_code_sets_cancel_reservation(
                db, run, queue, job_id, _SINGLE_JOB_ADAPTERS["code-sets"]
            ):
                return refusal
        else:
            from api.plan_pricing_projection_cancel import has_factor_cancel_fence

            if not (_is_queued_arq_cancel(run, metrics) or has_factor_cancel_fence(run)):
                return refusal
            _run_id, _importer, expected_queue, expected_job_id = _reconciliation_arq_identity(run)
            persisted_queue = str(metrics.get("queue") or "").strip()
            if (queue, job_id) != (expected_queue, expected_job_id) or (persisted_queue and persisted_queue != queue):
                return refusal
        receipt = await _reconcile_terminal_queue_member(pipe, run, queue, job_id, _arq_evidence_keys(job_id))
    except Exception:
        return {**refusal, "redis": False}
    return {
        "redis": True,
        "queue": queue,
        "job_id": job_id,
        "removed": receipt["removed"],
        "payload_absent": True,
    }


def _retry_child_params(
    current_run_map: dict[str, Any],
    run_id: str,
    retry_params_by_name: dict[str, Any],
) -> dict[str, Any]:
    current_params_by_name = current_run_map.get("params") if isinstance(current_run_map.get("params"), dict) else {}
    if COLLECTION_PROOF_PARAM in retry_params_by_name and retry_params_by_name[
        COLLECTION_PROOF_PARAM
    ] != current_params_by_name.get(COLLECTION_PROOF_PARAM):
        raise ValueError("Cigna collection retry cannot replace expected archive proof")
    from process.provider_directory_serving_recovery import OPERATION_PARAM, is_recovery_request

    if OPERATION_PARAM in current_params_by_name:
        is_recovery_request(str(current_run_map.get("importer") or ""), current_params_by_name)
        if any(
            key not in current_params_by_name or override_value != current_params_by_name[key]
            for key, override_value in retry_params_by_name.items()
        ):
            raise ValueError("provider_directory_serving_recovery_retry_scope_changed")
        return dict(current_params_by_name)
    if current_params_by_name.get("frozen_rate_file_set_protected") is True:
        raise ValueError("protected frozen runs cannot be retried through the public API")
    if current_params_by_name.get(DIRECT_RATE_FILE_PUBLIC_MARKER) is True:
        raise ValueError("protected direct runs cannot be retried through the public API")
    if current_run_map.get("importer") == "ptg" and (
        _has_ptg_full_rebuild_control(current_params_by_name) or _has_ptg_full_rebuild_control(retry_params_by_name)
    ):
        raise ValueError("full rebuild runs cannot be retried; create a new controlled rebuild attempt")
    child_params_by_name = {
        **current_params_by_name,
        **retry_params_by_name,
    }
    if COLLECTION_PROOF_PARAM in current_params_by_name:
        require_collection_request_match(current_params_by_name, child_params_by_name)
    if current_run_map.get("importer") == "mrf-source-discovery":
        root_run_id = str(
            current_params_by_name.get("mrf_discovery_root_run_id")
            or retry_params_by_name.get("mrf_discovery_root_run_id")
            or run_id
        ).strip()
        child_params_by_name["retry_of_run_id"] = run_id
        child_params_by_name["mrf_discovery_root_run_id"] = root_run_id
        return child_params_by_name
    if current_run_map.get("importer") != "provider-directory-fhir":
        return _params_for_import_run_storage(
            str(current_run_map.get("importer") or ""),
            child_params_by_name,
        )
    return retained_pagination_retry_params(current_params_by_name, run_id, child_params_by_name)


def _has_ptg_full_rebuild_control(params_by_name: dict[str, Any]) -> bool:
    return any(
        name in params_by_name
        for name in (
            _PTG_FULL_REBUILD_TOKEN_PARAM,
            _PTG_FULL_REBUILD_SCOPE_PARAM,
            _PTG_FULL_REBUILD_MARKER_PARAM,
        )
    )


async def retry_import_run(run_id: str, payload: dict[str, Any]) -> tuple[dict[str, Any], bool] | None:
    """Create a retry derived from an existing import run."""

    current = await get_import_run(run_id)
    if not current:
        return None
    current = await restore_collection_retry_proof(current, lambda: _read_control_run(run_id))
    if str(current.get("importer") or "") == "ptg":
        await require_not_wave_owned_run(db, run_id)
    retry_params = payload.get("retry_params") if isinstance(payload.get("retry_params"), dict) else {}
    child_run_payload_map = {
        "importer": current["importer"],
        "params": _retry_child_params(current, run_id, retry_params),
        "triggered_by": payload.get("triggered_by") or "api",
        "idempotency_key": payload.get("idempotency_key"),
        "schedule_id": current.get("schedule_id"),
        "subscription_id": current.get("subscription_id"),
        "source_file_import_id": current.get("source_file_import_id"),
        "import_id": current.get("import_id"),
        "retry_of_run_id": run_id,
    }
    if current["importer"] == mrf_acquisition.IMPORTER:
        child_run_payload_map["run_id"] = payload.get("run_id")
    return await create_import_run(child_run_payload_map)
