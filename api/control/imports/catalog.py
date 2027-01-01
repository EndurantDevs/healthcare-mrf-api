# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Control-plane importer catalog, constants, schemas, and TOC preview helpers."""

from __future__ import annotations

import asyncio
import datetime as dt
import logging
import uuid
from dataclasses import asdict, dataclass
from typing import Any

import click
from arq.constants import (
    in_progress_key_prefix,
    job_key_prefix,
    result_key_prefix,
    retry_key_prefix,
)

from api import control_overlay_admission as overlay_admission
from api import plan_pricing_build_admission as factor_admission
from api.control_imports_profiles import PROFILE_SOURCES as _PROFILE_SOURCES
from api.control_plan_pricing_em_attribution import em_attribution_registry_entry
from api.plan_pricing_worker_policy import projection_registry_entry
from api.scoped_catalog_publisher_worker import request_cancel as request_catalog_stop
from process import mrf_discovery_acquisition_guard as mrf_acquisition
from process.provider_directory_fhir_census_contract import ProviderDirectoryFHIRAcquisitionStrategy
from process.registry import (
    ALL_STATUS_IDEMPOTENCY_IMPORTERS,
    CANCELABLE_IMPORTERS,
    FINISH_IMPORTERS,
    PTG_CONTROL_QUEUE_BY_RESOURCE_CLASS,
    REGISTRY_EXPOSED_FUNCTION_IMPORTERS,
    build_single_job_adapters,
    importer_family,
)

ENGINE_NAME = "healthcare-mrf-api"
ACTIVE_STATUSES = {"queued", "starting", "running", "finalizing", "canceling"}
TERMINAL_STATUSES = {"succeeded", "failed", "canceled", "dead_letter"}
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

_SINGLE_JOB_ADAPTERS: dict[str, dict[str, Any]] = build_single_job_adapters()

_PTG_CONTROL_QUEUE_BY_RESOURCE_CLASS = dict(PTG_CONTROL_QUEUE_BY_RESOURCE_CLASS)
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

_CANCELABLE_IMPORTERS = set(CANCELABLE_IMPORTERS)
_FINISH_IMPORTERS = set(FINISH_IMPORTERS)
_PLAN_PRICING_PREWARM_PARAM_NAMES = frozenset({"plan_release_id", "serving_revision_id", "projection_id"})
_RUN_TIMESTAMP_KEYS = ("created_at", "started_at", "finished_at", "heartbeat_at")
_REEXPORT_ALIASES = (
    dt,
    factor_admission,
    _PROFILE_SOURCES,
    request_catalog_stop,
    mrf_acquisition,
)
_TASK_LINEAGE_FIELDS_BY_IMPORTER = {
    "mrf-source-discovery": ("retry_of_run_id",),
    "provider-directory-fhir": ("retry_of_run_id",),
}
_PROVIDER_DIRECTORY_ADMISSION_LOCK_KEY = "import-run-admission:provider-directory-fhir"
_HOSPITAL_PRICE_ADMISSION_LOCK_KEY = "import-run-admission:hospital-prices"
_MAX_PER_HOSPITAL_ADMISSION_LOCKS = 64
_NPI_ADMISSION_LOCK_KEY = "import-run-admission:npi"
_ENTITY_ADDRESS_IMPORTER = overlay_admission.ENTITY_ADDRESS_IMPORTER
_OVERLAY_BLOCKER_STALE_AFTER = overlay_admission.OVERLAY_BLOCKER_STALE_AFTER
_PROVIDER_DIRECTORY_ACQUISITION = overlay_admission.PROVIDER_DIRECTORY_ACQUISITION
_PROVIDER_DIRECTORY_SCOPED_ARTIFACT = overlay_admission.PROVIDER_DIRECTORY_SCOPED_ARTIFACT
_PROVIDER_DIRECTORY_SCOPED_RELATION_ARTIFACT = overlay_admission.PROVIDER_DIRECTORY_SCOPED_RELATION_ARTIFACT
_PROVIDER_DIRECTORY_SCOPED_SEED = overlay_admission.PROVIDER_DIRECTORY_SCOPED_SEED
_PROVIDER_DIRECTORY_GLOBAL_PROFILE = overlay_admission.PROVIDER_DIRECTORY_GLOBAL_PROFILE
_PROVIDER_DIRECTORY_EXCLUSIVE = overlay_admission.PROVIDER_DIRECTORY_EXCLUSIVE
_PROVIDER_DIRECTORY_RELATION_ARTIFACT_TARGETS = frozenset(
    {
        "dataset_network_plan",
        "dataset_affiliation_organization",
    }
)


def _imports_facade():
    import api.control_imports as facade

    return facade


def utc_now() -> dt.datetime:
    """Return a naive UTC timestamp for persisted control-plane records."""
    imports = _imports_facade()
    return imports.dt.datetime.now(imports.dt.UTC).replace(tzinfo=None)


def _option_type_name(option: click.Option) -> str:
    if isinstance(option.type, click.Choice):
        return "choice"
    name = getattr(option.type, "name", None)
    return str(name or option.type or "string")


def _param_schema(command: click.Command) -> list[dict[str, Any]]:
    imports = _imports_facade()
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
            "default": imports._json_safe_default(param.default),
            "help": param.help,
        }
        if isinstance(param.type, click.Choice):
            option_schema_by_name["choices"] = list(param.type.choices)
        parameter_schema_list.append(option_schema_by_name)
    return parameter_schema_list


def _registry_source_parameters(importer: str) -> list[dict[str, Any]]:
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

    hidden_names = _CONTROL_HIDDEN_PARAM_NAMES_BY_IMPORTER.get(importer, frozenset())
    return [
        parameter for parameter in _imports_facade()._param_schema(command) if parameter["name"] not in hidden_names
    ]


def _json_safe_default(raw_default: Any) -> Any:
    if raw_default is None or isinstance(raw_default, (str, int, float, bool)):
        return raw_default
    if isinstance(raw_default, (list, tuple)):
        return [_json_safe_default(entry) for entry in raw_default]
    if isinstance(raw_default, dict):
        return {str(key): _json_safe_default(entry) for key, entry in raw_default.items()}
    return None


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


def _custom_network_csv_registry_entry() -> dict[str, Any]:
    return {
        "name": "custom-network-csv",
        "engine": ENGINE_NAME,
        "family": "provider",
        "kind": "control",
        "lifecycle": "single",
        "schedulable": False,
        "cancelable": False,
        "retryable": True,
        "enqueue_adapter": "arq_single_job",
        "queue": "arq:CustomNetworkCSV",
        "depends_on": [],
        "params_schema": [
            {
                "name": "job_id",
                "opts": ["--job-id"],
                "required": True,
                "multiple": False,
                "is_flag": False,
                "type": "string",
                "default": None,
                "help": "Staged custom network CSV import job UUID.",
            }
        ],
    }


def importer_registry() -> list[dict[str, Any]]:
    """Describe the importer commands exposed by the public control API."""
    imports = _imports_facade()
    from process import process_group, process_group_end

    finish_commands = set(process_group_end.commands)
    importers: list[dict[str, Any]] = []
    for name, command in sorted(process_group.commands.items()):
        importers.append(
            {
                "name": name,
                "engine": ENGINE_NAME,
                "family": imports._importer_family(name),
                "kind": "discovered" if name == "ptg" else "scheduled",
                "lifecycle": "start_finish" if name in finish_commands else "single",
                "schedulable": name in imports._SINGLE_JOB_ADAPTERS,
                "cancelable": name in imports._CANCELABLE_IMPORTERS,
                "retryable": True,
                "enqueue_adapter": "arq_single_job" if name in imports._SINGLE_JOB_ADAPTERS else "pending",
                "queue": imports._SINGLE_JOB_ADAPTERS.get(name, {}).get("queue"),
                "params_schema": _control_param_schema(name, command),
                **(
                    {"function": imports._SINGLE_JOB_ADAPTERS[name]["function"]}
                    if name in REGISTRY_EXPOSED_FUNCTION_IMPORTERS
                    else {}
                ),
                **(
                    {"profile_source": dict(imports._PROFILE_SOURCES[name])} if name in imports._PROFILE_SOURCES else {}
                ),
            }
        )
    importers.extend(
        (
            projection_registry_entry(ENGINE_NAME),
            _plan_pricing_prewarm_registry_entry(),
            _plan_pricing_em_distance_registry_entry(),
            _membership_projection_registry_entry(),
            imports._code_pricing_registry_entry(),
            _custom_network_csv_registry_entry(),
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
    imports = _imports_facade()
    return {entry["name"] for entry in imports.importer_registry()}


def _importer_family(importer: str) -> str:
    return importer_family(importer)


def _new_run_id() -> str:
    return f"run_{uuid.uuid4().hex}"


def _quote_ident(identifier: str) -> str:
    return '"' + str(identifier).replace('"', '""') + '"'


def parse_ptg_toc_preview(preview_payload_map: dict[str, Any]) -> dict[str, Any]:
    """Parse and summarize an inline PTG table of contents."""
    from process.ptg_parts.source_jobs import parse_toc_catalog_entries

    toc_content = preview_payload_map.get("toc")
    if not isinstance(toc_content, dict):
        raise ValueError("toc must be an object")
    toc_url = str(preview_payload_map.get("toc_url") or "inline://toc")
    imports = _imports_facade()
    entries = parse_toc_catalog_entries(
        toc_content,
        toc_url=toc_url,
        plan_ids=imports._string_list(preview_payload_map.get("plan_ids")),
        plan_name_contains=imports._string_list(preview_payload_map.get("plan_name_contains")),
        plan_market_types=imports._string_list(preview_payload_map.get("plan_market_types")),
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


def _string_list(raw_values: Any) -> list[str] | None:
    if raw_values is None:
        return None
    if isinstance(raw_values, str):
        stripped = raw_values.strip()
        return [stripped] if stripped else None
    if isinstance(raw_values, (list, tuple)):
        normalized_text_list = [str(entry).strip() for entry in raw_values if str(entry).strip()]
        return normalized_text_list or None
    return None


def _normalize_triggered_by(raw_triggered_by: Any) -> str:
    triggered_by = str(raw_triggered_by or "api").strip() or "api"
    return triggered_by[:MAX_TRIGGERED_BY_LENGTH].rstrip("-_:. ") or "api"
