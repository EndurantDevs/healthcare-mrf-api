# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from process.registry_required_target_cli_preflight import preflight_module_arguments

preflight_module_arguments()

import asyncio
import json
import os

import click
from arq.worker import func as arq_func

try:
    import uvloop
except ImportError:
    uvloop = None


_ASYNCIO_RUN = asyncio.run


def run_import(coro):
    """Run an import coroutine with the supported event loop, preserving patched asyncio runners."""
    if uvloop is not None and asyncio.run is _ASYNCIO_RUN:
        return uvloop.run(coro)
    return asyncio.run(coro)


_run = run_import


async def _ptg_candidate_audit_startup(ctx):
    """Fail before DB/network work if the audit worker lost uvloop."""

    loop = asyncio.get_running_loop()
    if uvloop is None or not isinstance(loop, uvloop.Loop):
        raise RuntimeError("PTG candidate audit requires uvloop")
    await db_startup(ctx)


from process.address_archive_migration import main as initiate_address_archive_migration
from process.address_archive_migration import process_data as process_address_archive_migration_data
from process.address_formatted_address import (
    process_address_formatted_address,
    run_address_formatted_address_command,
)
from process.address_numeric_grid_alias_worker import main as initiate_address_numeric_grid_alias
from process.address_numeric_grid_alias_worker import (
    process_address_numeric_grid_alias_revoke,
    process_address_strict_source_backfill,
    run_address_alias_revoke_command,
    run_address_strict_source_backfill_command,
)
from process.address_numeric_grid_alias_worker import process_data as process_address_numeric_grid_alias_data
from process.alabama_profile import alabama_albme_profile
from process.attributes import main as initiate_plan_attributes
from process.attributes import (
    plan_attributes_control_start,
    process_attributes,
    process_benefits,
    process_prices,
    process_state_attributes,
    save_attributes,
)
from process.attributes import shutdown as attr_shutdown
from process.attributes import startup as attr_startup
from process.claims_pricing import claims_pricing_finalize, claims_pricing_process_chunk, claims_pricing_start
from process.claims_pricing import finish_main as finish_claims_pricing
from process.claims_pricing import main as initiate_claims_pricing
from process.clinical_reference import main as initiate_clinical_reference
from process.cms_care_compare_mapping import refresh_hospital_price_care_compare_links
from process.cms_doctors import main as initiate_cms_doctors
from process.cms_doctors import process_data as process_cms_doctors_data
from process.cms_doctors import shutdown as cms_doctors_shutdown
from process.cms_doctors import startup as cms_doctors_startup
from process.cms_npd_typed_worker import main as initiate_cms_npd
from process.cms_npd_typed_worker import process_data as process_cms_npd_data
from process.cms_npd_typed_worker import shutdown as cms_npd_shutdown
from process.cms_npd_typed_worker import startup as cms_npd_startup
from process.cms_open_payments_trials import cms_open_payments_trials_profile
from process.cms_order_referring import cms_order_referring_profile
from process.cms_star_ratings import main as initiate_cms_star_ratings
from process.cms_star_ratings import process_data as process_cms_star_ratings_data
from process.cms_star_ratings import shutdown as cms_star_ratings_shutdown
from process.cms_star_ratings import startup as cms_star_ratings_startup
from process.code_sets import main as initiate_code_sets
from process.colorado_profile import colorado_dora_profile
from process.connecticut_profile import connecticut_dcp_profile
from process.control_lifecycle import (
    _flush_terminal_status_events,
    mark_control_run,
)
from process.control_lifecycle import (
    control_single_job_start as _control_single_job_start,
)
from process.delaware_profile import delaware_dpr_profile
from process.drug_claims import drug_claims_finalize, drug_claims_process_chunk, drug_claims_start
from process.drug_claims import finish_main as finish_drug_claims
from process.drug_claims import main as initiate_drug_claims
from process.entity_address_unified import main as initiate_entity_address_unified
from process.entity_address_unified import process_data as process_entity_address_unified_data
from process.entity_address_unified import shutdown as entity_address_unified_shutdown
from process.entity_address_unified import startup as entity_address_unified_startup
from process.ext.utils import db_startup
from process.facility_anchors import main as initiate_facility_anchors
from process.facility_anchors import process_data as process_facility_anchors_data
from process.facility_anchors import shutdown as facility_anchors_shutdown
from process.facility_anchors import startup as facility_anchors_startup
from process.florida_mqa_profile import florida_mqa_profile
from process.geo_census_import import geo_census_lookup
from process.geo_import import geo_lookup
from process.hospital_prices import main as initiate_hospital_prices
from process.hospital_prices import process_data as process_hospital_prices_data
from process.illinois_profile import illinois_idfpr_profile
from process.initial import finish_main as finish_mrf
from process.initial import main as initiate_mrf
from process.initial import (
    mrf_worker_shutdown,
    process_formulary,
    process_json_index,
    process_plan,
    process_provider,
    save_mrf_data,
)
from process.initial import shutdown as shutdown_mrf
from process.initial import startup as initial_startup
from process.kansas_profile import kansas_ksbha_profile
from process.kentucky_profile import kentucky_kbml_profile
from process.lodes import main as initiate_lodes
from process.lodes import process_data as process_lodes_data
from process.lodes import shutdown as lodes_shutdown
from process.lodes import startup as lodes_startup
from process.maryland_profile import maryland_mbp_profile
from process.massachusetts_profile import massachusetts_borim_profile
from process.medicare_enrollment import main as initiate_medicare_enrollment
from process.medicare_enrollment import process_data as process_medicare_enrollment_data
from process.medicare_enrollment import shutdown as medicare_enrollment_shutdown
from process.medicare_enrollment import startup as medicare_enrollment_startup
from process.mrf_initial_control import init_file
from process.mrf_source_discovery import main as initiate_mrf_source_discovery
from process.mrf_source_discovery import process_data as process_mrf_source_discovery_data
from process.mrf_source_discovery import shutdown as mrf_source_discovery_shutdown
from process.mrf_source_discovery import startup as mrf_source_discovery_startup
from process.ms_drg import main as initiate_ms_drg
from process.new_jersey_profile import new_jersey_njhcp_profile
from process.new_york_profile import new_york_nypp_profile
from process.npi import main as initiate_npi
from process.npi import shutdown as npi_shutdown
from process.npi import startup as npi_startup
from process.nucc import main as initiate_nucc
from process.nucc import process_data as process_nucc_data
from process.nucc import shutdown as nucc_shutdown
from process.nucc import startup as nucc_startup
from process.openaddresses import main as initiate_openaddresses
from process.openaddresses import process_data as process_openaddresses_data
from process.openaddresses import shutdown as openaddresses_shutdown
from process.openaddresses import startup as openaddresses_startup
from process.oregon_profile import oregon_omb_profile
from process.partd_formulary_network import (
    finish_main as finish_partd_formulary_network,
)
from process.partd_formulary_network import (
    main as initiate_partd_formulary_network,
)
from process.partd_formulary_network import (
    partd_formulary_network_finalize,
    partd_formulary_network_process_chunk,
    partd_formulary_network_start,
)
from process.pharmacy_economics import main as initiate_pharmacy_economics
from process.pharmacy_economics import process_data as process_pharmacy_economics_data
from process.pharmacy_economics import shutdown as pharmacy_economics_shutdown
from process.pharmacy_economics import startup as pharmacy_economics_startup
from process.pharmacy_license import (
    finish_main as finish_pharmacy_license,
)
from process.pharmacy_license import (
    main as initiate_pharmacy_license,
)
from process.pharmacy_license import (
    pharmacy_license_finalize,
    pharmacy_license_start,
)
from process.places_zcta import main as initiate_places_zcta
from process.places_zcta import process_data as process_places_zcta_data
from process.places_zcta import shutdown as places_zcta_shutdown
from process.places_zcta import startup as places_zcta_startup
from process.provider_directory_admission_seal import (
    backfill_provider_directory_admission_seal,
)
from process.provider_directory_fhir import (
    PROVIDER_DIRECTORY_REFRESH_PRESETS,
)
from process.provider_directory_fhir import (
    main as initiate_provider_directory_fhir,
)
from process.provider_directory_fhir import (
    process_data as process_provider_directory_fhir_data,
)
from process.provider_directory_fhir import (
    shutdown as provider_directory_fhir_shutdown,
)
from process.provider_directory_fhir import (
    startup as provider_directory_fhir_startup,
)
from process.provider_directory_fhir_census_contract import (
    acquisition_strategy_values as provider_directory_acquisition_strategy_values,
)
from process.provider_directory_selection_receipt_backfill import (
    backfill_provider_directory_selection_receipt,
)
from process.provider_enrichment import main as initiate_provider_enrichment
from process.provider_enrichment import process_data as process_provider_enrichment_data
from process.provider_enrichment import save_provider_enrichment_data
from process.provider_enrichment import shutdown as provider_enrichment_shutdown
from process.provider_enrichment import startup as provider_enrichment_startup
from process.provider_quality import finish_main as finish_provider_quality
from process.provider_quality import main as initiate_provider_quality
from process.provider_quality import (
    provider_quality_finalize,
    provider_quality_materialize_domain_shard,
    provider_quality_materialize_lsh_shard,
    provider_quality_materialize_measure_shard,
    provider_quality_materialize_score_shard,
    provider_quality_process_chunk,
    provider_quality_start,
)
from process.ptg import main as initiate_ptg
from process.ptg_candidate_audit import main as initiate_ptg_candidate_audit
from process.ptg_control import ptg_control_start
from process.redis_config import build_redis_settings
from process.rhode_island_profile import rhode_island_doh_profile
from process.serialization import deserialize_job, serialize_job
from process.tennessee_profile import tennessee_tdh_profile
from process.terminology_synonyms import main as initiate_terminology_synonyms
from process.texas_profile import texas_tmb_profile
from process.virginia_profile import virginia_bom_profile
from process.washington_profile import washington_doh_profile

control_single_job_start = arq_func(_control_single_job_start, max_tries=1)


async def _hospital_price_control_single_job_start(ctx, task=None, **arq_metadata):
    """Run only the control target assigned to the credential-bearing worker."""

    if not isinstance(task, dict) or (
        task.get("importer") != "hospital-prices"
        or task.get("target_module") != "process.hospital_prices"
        or task.get("target_function") != "process_data"
        or task.get("call_style", "ctx_task") != "ctx_task"
        or task.get("run_shutdown", False) is not False
        or not isinstance(task.get("task"), dict)
    ):
        run_id = task.get("run_id") if isinstance(task, dict) else None
        if type(run_id) is str and (run_id := run_id.strip()):
            is_marked = await mark_control_run(
                run_id,
                status="failed",
                phase_detail="hospital price control target rejected",
                progress_message="target rejected",
                error={
                    "code": "control_target_rejected",
                    "message": "HospitalPrices control target is not allowed",
                },
                expected_state=("hospital-prices", "queued"),
            )
            if is_marked:
                await _flush_terminal_status_events(run_id)
        raise ValueError("HospitalPrices control target is not allowed")
    return await _control_single_job_start(ctx, task, **arq_metadata)


class MRF:
    functions = [init_file, save_mrf_data, process_plan, process_json_index, process_provider, process_formulary]
    on_startup = initial_startup
    on_shutdown = mrf_worker_shutdown
    max_jobs = int(os.environ.get("HLTHPRT_MAX_MRF_JOBS")) if os.environ.get("HLTHPRT_MAX_MRF_JOBS") else 20
    queue_read_limit = (
        int(os.environ.get("HLTHPRT_MRF_QUEUE_READ_LIMIT"))
        if os.environ.get("HLTHPRT_MRF_QUEUE_READ_LIMIT")
        else 2 * max_jobs
    )
    job_timeout = int(os.environ.get("HLTHPRT_MRF_JOB_TIMEOUT")) if os.environ.get("HLTHPRT_MRF_JOB_TIMEOUT") else 7200
    burst = True
    queue_name = "arq:MRF"
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


def _worker_int_env(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, "").strip() or default)
    except ValueError:
        return default


def _npi_job_timeout() -> int:
    """Return the bounded NPI worker timeout for full evidence replay."""

    return max(_worker_int_env("HLTHPRT_NPI_JOB_TIMEOUT", 86400), 1)


def _ptg_max_jobs(name: str, default: int) -> int:
    return max(_worker_int_env(name, default), 1)


def _ptg_queue_read_limit(name: str, max_jobs: int) -> int:
    raw = os.environ.get(name)
    if raw:
        try:
            return max(int(raw), 1)
        except ValueError:
            return max(16, 4 * max_jobs)
    return max(16, 4 * max_jobs)


def _ptg_job_timeout(name: str | None = None) -> int:
    default = _worker_int_env("HLTHPRT_PTG_JOB_TIMEOUT", 172800)
    if name:
        return max(_worker_int_env(name, default), 1)
    return max(default, 1)


def _ptg_control_functions(timeout: int):
    return [arq_func(ptg_control_start, timeout=timeout, max_tries=1)]


class PTG:
    on_startup = db_startup
    max_jobs = int(os.environ.get("HLTHPRT_MAX_PTG_JOBS")) if os.environ.get("HLTHPRT_MAX_PTG_JOBS") else 1
    queue_read_limit = (
        int(os.environ.get("HLTHPRT_PTG_QUEUE_READ_LIMIT"))
        if os.environ.get("HLTHPRT_PTG_QUEUE_READ_LIMIT")
        else max(16, 4 * max_jobs)
    )
    job_timeout = _ptg_job_timeout()
    functions = _ptg_control_functions(job_timeout)
    burst = True
    queue_name = "arq:PTG"
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class PTGSmall:
    on_startup = db_startup
    max_jobs = _ptg_max_jobs("HLTHPRT_MAX_PTG_SMALL_JOBS", 16)
    queue_read_limit = _ptg_queue_read_limit("HLTHPRT_PTG_SMALL_QUEUE_READ_LIMIT", max_jobs)
    job_timeout = _ptg_job_timeout("HLTHPRT_PTG_SMALL_JOB_TIMEOUT")
    functions = _ptg_control_functions(job_timeout)
    burst = True
    queue_name = "arq:PTGSmall"
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class PTGNormal:
    on_startup = db_startup
    max_jobs = _ptg_max_jobs("HLTHPRT_MAX_PTG_NORMAL_JOBS", 8)
    queue_read_limit = _ptg_queue_read_limit("HLTHPRT_PTG_NORMAL_QUEUE_READ_LIMIT", max_jobs)
    job_timeout = _ptg_job_timeout("HLTHPRT_PTG_NORMAL_JOB_TIMEOUT")
    functions = _ptg_control_functions(job_timeout)
    burst = True
    queue_name = "arq:PTGNormal"
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class PTGLarge:
    on_startup = db_startup
    max_jobs = _ptg_max_jobs("HLTHPRT_MAX_PTG_LARGE_JOBS", 3)
    queue_read_limit = _ptg_queue_read_limit("HLTHPRT_PTG_LARGE_QUEUE_READ_LIMIT", max_jobs)
    job_timeout = _ptg_job_timeout("HLTHPRT_PTG_LARGE_JOB_TIMEOUT")
    functions = _ptg_control_functions(job_timeout)
    burst = True
    queue_name = "arq:PTGLarge"
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class PTGHuge:
    on_startup = db_startup
    max_jobs = _ptg_max_jobs("HLTHPRT_MAX_PTG_HUGE_JOBS", 1)
    queue_read_limit = _ptg_queue_read_limit("HLTHPRT_PTG_HUGE_QUEUE_READ_LIMIT", max_jobs)
    job_timeout = _ptg_job_timeout("HLTHPRT_PTG_HUGE_JOB_TIMEOUT")
    functions = _ptg_control_functions(job_timeout)
    burst = True
    queue_name = "arq:PTGHuge"
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class PTGCandidateAudit:
    functions = [control_single_job_start]
    on_startup = _ptg_candidate_audit_startup
    max_jobs = max(
        _worker_int_env("HLTHPRT_MAX_PTG_CANDIDATE_AUDIT_JOBS", 1),
        1,
    )
    queue_read_limit = max(
        _worker_int_env(
            "HLTHPRT_PTG_CANDIDATE_AUDIT_QUEUE_READ_LIMIT",
            max_jobs,
        ),
        1,
    )
    queue_name = "arq:PTGCandidateAudit"
    job_timeout = _worker_int_env(
        "HLTHPRT_PTG_CANDIDATE_AUDIT_JOB_TIMEOUT",
        172800,
    )
    burst = True
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class MRF_start:
    functions = [init_file]
    on_startup = initial_startup
    max_jobs = 20
    queue_read_limit = 10
    job_timeout = 3600
    burst = True
    queue_name = "arq:MRF_start"
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class MRF_finish:
    functions = [arq_func(shutdown_mrf, name="shutdown")]
    on_startup = db_startup
    max_jobs = (
        int(os.environ.get("HLTHPRT_MAX_MRF_FINISH_JOBS")) if os.environ.get("HLTHPRT_MAX_MRF_FINISH_JOBS") else 1
    )
    queue_read_limit = max_jobs
    # Network identity, address receipts and the plan search summary exceeded four hours on a full import.
    job_timeout = int(os.environ.get("HLTHPRT_MRF_FINISH_JOB_TIMEOUT") or 43200)
    burst = True
    queue_name = "arq:MRF_finish"
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class Attributes:
    functions = [
        process_attributes,
        process_state_attributes,
        process_prices,
        process_benefits,
        save_attributes,
        control_single_job_start,
        plan_attributes_control_start,
    ]
    on_startup = attr_startup
    on_shutdown = attr_shutdown
    max_jobs = 20
    queue_read_limit = 5
    queue_name = "arq:Attributes"
    job_timeout = 3600
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class CodeSets:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 2
    queue_name = "arq:CodeSets"
    job_timeout = 3600
    burst = True
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class MSDRG:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 2
    queue_name = "arq:MSDRG"
    job_timeout = 86400
    burst = True
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class ClinicalReference:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 2
    queue_name = "arq:ClinicalReference"
    job_timeout = 86400
    burst = True
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class TerminologySynonyms:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 2
    queue_name = "arq:TerminologySynonyms"
    job_timeout = 3600
    burst = True
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class Geo:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 2
    queue_name = "arq:Geo"
    job_timeout = 3600
    burst = True
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class GeoCensus:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 2
    queue_name = "arq:GeoCensus"
    job_timeout = 3600
    burst = True
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class NPI:
    functions = [control_single_job_start]
    on_startup = npi_startup
    on_shutdown = npi_shutdown
    max_jobs = int(os.environ.get("HLTHPRT_MAX_NPI_JOBS")) if os.environ.get("HLTHPRT_MAX_NPI_JOBS") else 1
    queue_read_limit = (
        int(os.environ.get("HLTHPRT_NPI_QUEUE_READ_LIMIT"))
        if os.environ.get("HLTHPRT_NPI_QUEUE_READ_LIMIT")
        else 2 * max_jobs
    )
    queue_name = "arq:NPI"
    job_timeout = _npi_job_timeout()
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class NUCC:
    functions = [process_nucc_data, control_single_job_start]
    on_startup = nucc_startup
    on_shutdown = nucc_shutdown
    max_jobs = 20
    queue_read_limit = 5
    queue_name = "arq:NUCC"
    job_timeout = 86400
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class ClaimsPricing:
    functions = [claims_pricing_start, claims_pricing_process_chunk]
    on_startup = db_startup
    max_jobs = int(os.environ.get("HLTHPRT_MAX_CLAIMS_JOBS")) if os.environ.get("HLTHPRT_MAX_CLAIMS_JOBS") else 20
    queue_read_limit = 2 * max_jobs
    queue_name = "arq:ClaimsPricing"
    job_timeout = 86400
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class ClaimsProcedures(ClaimsPricing):
    queue_name = "arq:ClaimsPricing"


class ClaimsPricing_finish:
    functions = [claims_pricing_finalize]
    on_startup = db_startup
    max_jobs = (
        int(os.environ.get("HLTHPRT_MAX_CLAIMS_FINISH_JOBS")) if os.environ.get("HLTHPRT_MAX_CLAIMS_FINISH_JOBS") else 5
    )
    queue_read_limit = 2 * max_jobs
    queue_name = "arq:ClaimsPricing_finish"
    job_timeout = 86400
    max_tries = (
        int(os.environ.get("HLTHPRT_CLAIMS_FINALIZE_MAX_TRIES"))
        if os.environ.get("HLTHPRT_CLAIMS_FINALIZE_MAX_TRIES")
        else 720
    )
    burst = True
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class ClaimsProcedures_finish(ClaimsPricing_finish):
    queue_name = "arq:ClaimsPricing_finish"


class DrugClaims:
    functions = [drug_claims_start, drug_claims_process_chunk]
    on_startup = db_startup
    max_jobs = (
        int(os.environ.get("HLTHPRT_MAX_DRUG_CLAIMS_JOBS")) if os.environ.get("HLTHPRT_MAX_DRUG_CLAIMS_JOBS") else 20
    )
    queue_read_limit = 2 * max_jobs
    queue_name = "arq:DrugClaims"
    job_timeout = 86400
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class DrugClaims_finish:
    functions = [drug_claims_finalize]
    on_startup = db_startup
    max_jobs = (
        int(os.environ.get("HLTHPRT_MAX_DRUG_CLAIMS_FINISH_JOBS"))
        if os.environ.get("HLTHPRT_MAX_DRUG_CLAIMS_FINISH_JOBS")
        else 5
    )
    queue_read_limit = 2 * max_jobs
    queue_name = "arq:DrugClaims_finish"
    job_timeout = 86400
    max_tries = (
        int(os.environ.get("HLTHPRT_DRUG_CLAIMS_FINALIZE_MAX_TRIES"))
        if os.environ.get("HLTHPRT_DRUG_CLAIMS_FINALIZE_MAX_TRIES")
        else int(os.environ.get("HLTHPRT_CLAIMS_FINALIZE_MAX_TRIES", 720))
    )
    burst = True
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class ProviderQuality:
    functions = [
        provider_quality_start,
        provider_quality_process_chunk,
        provider_quality_materialize_lsh_shard,
        provider_quality_materialize_measure_shard,
        provider_quality_materialize_domain_shard,
        provider_quality_materialize_score_shard,
    ]
    on_startup = db_startup
    max_jobs = (
        int(os.environ.get("HLTHPRT_MAX_PROVIDER_QUALITY_JOBS"))
        if os.environ.get("HLTHPRT_MAX_PROVIDER_QUALITY_JOBS")
        else int(os.environ.get("HLTHPRT_PROVIDER_QUALITY_SHARD_PARALLELISM", 8))
    )
    queue_read_limit = 2 * max_jobs
    queue_name = "arq:ProviderQuality"
    job_timeout = 86400
    max_tries = (
        int(os.environ.get("HLTHPRT_PROVIDER_QUALITY_MATERIALIZE_SHARD_MAX_TRIES"))
        if os.environ.get("HLTHPRT_PROVIDER_QUALITY_MATERIALIZE_SHARD_MAX_TRIES")
        else 20
    )
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class ProviderQuality_finish:
    functions = [
        provider_quality_finalize,
        provider_quality_materialize_lsh_shard,
        provider_quality_materialize_measure_shard,
        provider_quality_materialize_domain_shard,
        provider_quality_materialize_score_shard,
    ]
    on_startup = db_startup
    max_jobs = (
        int(os.environ.get("HLTHPRT_MAX_PROVIDER_QUALITY_FINISH_JOBS"))
        if os.environ.get("HLTHPRT_MAX_PROVIDER_QUALITY_FINISH_JOBS")
        else 5
    )
    queue_read_limit = 2 * max_jobs
    queue_name = "arq:ProviderQuality_finish"
    job_timeout = 86400
    max_tries = (
        int(os.environ.get("HLTHPRT_PROVIDER_QUALITY_FINALIZE_MAX_TRIES"))
        if os.environ.get("HLTHPRT_PROVIDER_QUALITY_FINALIZE_MAX_TRIES")
        else 720
    )
    burst = True
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class ProviderEnrichment:
    functions = [process_provider_enrichment_data, save_provider_enrichment_data, control_single_job_start]
    on_startup = provider_enrichment_startup
    on_shutdown = provider_enrichment_shutdown
    max_jobs = (
        int(os.environ.get("HLTHPRT_MAX_PROVIDER_ENRICHMENT_JOBS"))
        if os.environ.get("HLTHPRT_MAX_PROVIDER_ENRICHMENT_JOBS")
        else 20
    )
    queue_read_limit = 2 * max_jobs
    queue_name = "arq:ProviderEnrichment"
    job_timeout = 86400
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class ProviderEnrichment_finish:
    functions = [provider_enrichment_shutdown]
    on_startup = db_startup
    max_jobs = (
        int(os.environ.get("HLTHPRT_MAX_PROVIDER_ENRICHMENT_FINISH_JOBS"))
        if os.environ.get("HLTHPRT_MAX_PROVIDER_ENRICHMENT_FINISH_JOBS")
        else 5
    )
    queue_read_limit = 2 * max_jobs
    queue_name = "arq:ProviderEnrichment_finish"
    job_timeout = 86400
    burst = True
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


PROVIDER_DIRECTORY_MIN_JOB_TIMEOUT_SECONDS = 144 * 60 * 60


class ProviderDirectoryFHIR:
    functions = [process_provider_directory_fhir_data, control_single_job_start]
    on_startup = provider_directory_fhir_startup
    on_shutdown = provider_directory_fhir_shutdown
    max_jobs = (
        int(os.environ.get("HLTHPRT_MAX_PROVIDER_DIRECTORY_FHIR_JOBS"))
        if os.environ.get("HLTHPRT_MAX_PROVIDER_DIRECTORY_FHIR_JOBS")
        else 2
    )
    queue_read_limit = 2 * max_jobs
    queue_name = "arq:ProviderDirectoryFHIR"
    job_timeout = max(
        _worker_int_env(
            "HLTHPRT_PROVIDER_DIRECTORY_FHIR_JOB_TIMEOUT",
            PROVIDER_DIRECTORY_MIN_JOB_TIMEOUT_SECONDS,
        ),
        PROVIDER_DIRECTORY_MIN_JOB_TIMEOUT_SECONDS,
    )
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


from process.provider_profile_source_completion import source_profile_finish, source_profile_finish_startup


class SourceProfile_finish:
    functions = [source_profile_finish]
    on_startup = source_profile_finish_startup
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:SourceProfile_finish"
    job_timeout = 300
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class FloridaMQAProfile:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:FloridaMQAProfile"
    job_timeout = 24 * 60 * 60
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class MassachusettsBORIMProfile:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:MassachusettsBORIMProfile"
    job_timeout = 24 * 60 * 60
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class KentuckyKBMLProfile:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:KentuckyKBMLProfile"
    job_timeout = 24 * 60 * 60
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class TennesseeTDHProfile:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:TennesseeTDHProfile"
    job_timeout = 24 * 60 * 60
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class RhodeIslandDOHProfile:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:RhodeIslandDOHProfile"
    job_timeout = 24 * 60 * 60
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class NewYorkNYPPProfile:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:NewYorkNYPPProfile"
    job_timeout = max(_worker_int_env("HLTHPRT_NYPP_DEADLINE_SECONDS", 0) + 300, 24 * 60 * 60)
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class IllinoisIDFPRProfile:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:IllinoisIDFPRProfile"
    job_timeout = 24 * 60 * 60
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class TexasTMBProfile:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:TexasTMBProfile"
    job_timeout = 24 * 60 * 60
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class WashingtonDOHProfile:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:WashingtonDOHProfile"
    job_timeout = 24 * 60 * 60
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class ConnecticutDCPProfile:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:ConnecticutDCPProfile"
    job_timeout = 24 * 60 * 60
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class ColoradoDORAProfile:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:ColoradoDORAProfile"
    job_timeout = 24 * 60 * 60
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class VirginiaBOMProfile:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:VirginiaBOMProfile"
    job_timeout = 24 * 60 * 60
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class NewJerseyNJHCPProfile:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:NewJerseyNJHCPProfile"
    job_timeout = 24 * 60 * 60
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class MarylandMBPProfile:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:MarylandMBPProfile"
    job_timeout = 24 * 60 * 60
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class AlabamaALBMEProfile:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:AlabamaALBMEProfile"
    job_timeout = 24 * 60 * 60
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class DelawareDPRProfile:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:DelawareDPRProfile"
    job_timeout = 24 * 60 * 60
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class OregonOMBProfile:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:OregonOMBProfile"
    job_timeout = 24 * 60 * 60
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class KansasKSBHAProfile:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:KansasKSBHAProfile"
    job_timeout = 24 * 60 * 60
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class CMSOrderReferring:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:CMSOrderReferring"
    job_timeout = 24 * 60 * 60
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class CMSOpenPaymentsTrials:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:CMSOpenPaymentsTrials"
    job_timeout = 24 * 60 * 60
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class PartDFormularyNetwork:
    functions = [partd_formulary_network_start, partd_formulary_network_process_chunk]
    on_startup = db_startup
    max_jobs = int(os.environ.get("HLTHPRT_MAX_PARTD_JOBS")) if os.environ.get("HLTHPRT_MAX_PARTD_JOBS") else 4
    queue_read_limit = 2 * max_jobs
    queue_name = "arq:PartDFormularyNetwork"
    job_timeout = 86400
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class PartDFormularyNetwork_finish:
    functions = [partd_formulary_network_finalize]
    on_startup = db_startup
    max_jobs = (
        int(os.environ.get("HLTHPRT_MAX_PARTD_FINISH_JOBS")) if os.environ.get("HLTHPRT_MAX_PARTD_FINISH_JOBS") else 4
    )
    queue_read_limit = 2 * max_jobs
    queue_name = "arq:PartDFormularyNetwork_finish"
    job_timeout = 3600
    burst = True
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class PharmacyLicense:
    functions = [pharmacy_license_start]
    on_startup = db_startup
    max_jobs = (
        int(os.environ.get("HLTHPRT_MAX_PHARM_LICENSE_JOBS")) if os.environ.get("HLTHPRT_MAX_PHARM_LICENSE_JOBS") else 4
    )
    queue_read_limit = 2 * max_jobs
    queue_name = "arq:PharmacyLicense"
    job_timeout = 86400
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class PharmacyLicense_finish:
    functions = [pharmacy_license_finalize]
    on_startup = db_startup
    max_jobs = (
        int(os.environ.get("HLTHPRT_MAX_PHARM_LICENSE_FINISH_JOBS"))
        if os.environ.get("HLTHPRT_MAX_PHARM_LICENSE_FINISH_JOBS")
        else 4
    )
    queue_read_limit = 2 * max_jobs
    queue_name = "arq:PharmacyLicense_finish"
    job_timeout = 3600
    burst = True
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class PlacesZcta:
    functions = [process_places_zcta_data, control_single_job_start]
    on_startup = places_zcta_startup
    on_shutdown = places_zcta_shutdown
    max_jobs = (
        int(os.environ.get("HLTHPRT_MAX_PLACES_ZCTA_JOBS")) if os.environ.get("HLTHPRT_MAX_PLACES_ZCTA_JOBS") else 4
    )
    queue_read_limit = 2 * max_jobs
    queue_name = "arq:PlacesZcta"
    job_timeout = 86400
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class PlacesZcta_finish:
    functions = [places_zcta_shutdown]
    on_startup = db_startup
    max_jobs = (
        int(os.environ.get("HLTHPRT_MAX_PLACES_ZCTA_FINISH_JOBS"))
        if os.environ.get("HLTHPRT_MAX_PLACES_ZCTA_FINISH_JOBS")
        else 4
    )
    queue_read_limit = 2 * max_jobs
    queue_name = "arq:PlacesZcta_finish"
    job_timeout = 3600
    burst = True
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class LODES:
    functions = [process_lodes_data, control_single_job_start]
    on_startup = lodes_startup
    on_shutdown = lodes_shutdown
    max_jobs = 4
    queue_read_limit = 8
    queue_name = "arq:LODES"
    job_timeout = 86400
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class LODES_finish:
    functions = [lodes_shutdown]
    on_startup = db_startup
    max_jobs = 4
    queue_read_limit = 8
    queue_name = "arq:LODES_finish"
    job_timeout = 3600
    burst = True
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class MedicareEnrollment:
    functions = [process_medicare_enrollment_data, control_single_job_start]
    on_startup = medicare_enrollment_startup
    on_shutdown = medicare_enrollment_shutdown
    max_jobs = 4
    queue_read_limit = 8
    queue_name = "arq:MedicareEnrollment"
    job_timeout = 86400
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class MedicareEnrollment_finish:
    functions = [medicare_enrollment_shutdown]
    on_startup = db_startup
    max_jobs = 4
    queue_read_limit = 8
    queue_name = "arq:MedicareEnrollment_finish"
    job_timeout = 3600
    burst = True
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class CMSDoctors:
    functions = [process_cms_doctors_data, control_single_job_start]
    on_startup = cms_doctors_startup
    on_shutdown = cms_doctors_shutdown
    max_jobs = 4
    queue_read_limit = 8
    queue_name = "arq:CMSDoctors"
    job_timeout = 86400
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class CMSNPD:
    functions = [process_cms_npd_data, control_single_job_start]
    on_startup = cms_npd_startup
    on_shutdown = cms_npd_shutdown
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:CMSNPD"
    job_timeout = 21600
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class CMSDoctors_finish:
    functions = [cms_doctors_shutdown]
    on_startup = db_startup
    max_jobs = 4
    queue_read_limit = 8
    queue_name = "arq:CMSDoctors_finish"
    job_timeout = 3600
    burst = True
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class FacilityAnchors:
    functions = [process_facility_anchors_data, control_single_job_start]
    on_startup = facility_anchors_startup
    on_shutdown = facility_anchors_shutdown
    max_jobs = 1
    queue_read_limit = 2
    queue_name = "arq:FacilityAnchors"
    job_timeout = 86400
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class FacilityAnchors_finish:
    functions = [facility_anchors_shutdown]
    on_startup = db_startup
    max_jobs = 4
    queue_read_limit = 8
    queue_name = "arq:FacilityAnchors_finish"
    job_timeout = 3600
    burst = True
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class CMSStarRatings:
    functions = [arq_func(process_cms_star_ratings_data, name="process_data"), control_single_job_start]
    on_startup = cms_star_ratings_startup
    on_shutdown = cms_star_ratings_shutdown
    max_jobs = 1
    queue_read_limit = 2
    queue_name = "arq:CMSStarRatings"
    job_timeout = 86400
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class PharmacyEconomics:
    functions = [process_pharmacy_economics_data, control_single_job_start]
    on_startup = pharmacy_economics_startup
    on_shutdown = pharmacy_economics_shutdown
    max_jobs = 4
    queue_read_limit = 8
    queue_name = "arq:PharmacyEconomics"
    job_timeout = 86400
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class PharmacyEconomics_finish:
    functions = [pharmacy_economics_shutdown]
    on_startup = db_startup
    max_jobs = 4
    queue_read_limit = 8
    queue_name = "arq:PharmacyEconomics_finish"
    job_timeout = 3600
    burst = True
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class EntityAddressUnified:
    functions = [process_entity_address_unified_data, control_single_job_start]
    on_startup = entity_address_unified_startup
    on_shutdown = entity_address_unified_shutdown
    max_jobs = 1
    # Control-launched workers use targeted worker-once (scan limit 10,000);
    # direct burst invocations scan up to 16 leading entries past occupied locks.
    queue_read_limit = 16
    queue_name = "arq:EntityAddressUnified"
    job_timeout = 86400
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class EntityAddressUnified_finish:
    functions = [entity_address_unified_shutdown]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 2
    queue_name = "arq:EntityAddressUnified_finish"
    job_timeout = 3600
    burst = True
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class AddressArchive:
    functions = [
        process_address_archive_migration_data,
        process_address_numeric_grid_alias_data,
        process_address_numeric_grid_alias_revoke,
        process_address_strict_source_backfill,
        process_address_formatted_address,
        control_single_job_start,
    ]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 2
    queue_name = "arq:AddressArchive"
    job_timeout = 86400
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class OpenAddresses:
    functions = [
        arq_func(process_openaddresses_data, name="process_data"),
        control_single_job_start,
    ]
    on_startup = openaddresses_startup
    on_shutdown = openaddresses_shutdown
    max_jobs = 1
    queue_read_limit = 2
    queue_name = "arq:OpenAddresses"
    job_timeout = (
        int(os.environ.get("HLTHPRT_OPENADDRESSES_JOB_TIMEOUT"))
        if os.environ.get("HLTHPRT_OPENADDRESSES_JOB_TIMEOUT")
        else 86400
    )
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class MRFSourceDiscovery:
    functions = [process_mrf_source_discovery_data, control_single_job_start]
    on_startup = mrf_source_discovery_startup
    on_shutdown = mrf_source_discovery_shutdown
    max_jobs = 1
    queue_read_limit = 2
    queue_name = "arq:MRFSourceDiscovery"
    job_timeout = 86400
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


class HospitalPrices:
    functions = [
        process_hospital_prices_data,
        arq_func(
            _hospital_price_control_single_job_start,
            name="control_single_job_start",
            max_tries=1,
        ),
    ]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 2
    queue_name = "arq:HospitalPrices"
    job_timeout = max(_worker_int_env("HLTHPRT_HOSPITAL_PRICE_JOB_TIMEOUT", 604800), 1)
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


@click.group()
def process_group():
    """
    Initiate run of importers
    """


@click.group()
def process_group_end():
    """
    Finalize run of importers
    """


@click.command(help="Run CMSGOV MRF Import")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
def mrf(test: bool):
    """Run the CMS machine-readable-file importer."""
    _run(initiate_mrf(test_mode=test))


@click.command(help="Finish CMSGOV MRF Import")
@click.option("--test", is_flag=True, help="Finalize the test-schema import.")
@click.option("--import-id", help="Override the import_id/import_date used during finalize.")
def mrf_end(test: bool, import_id: str | None):
    """Finalize one CMS machine-readable-file import."""
    _run(finish_mrf(test_mode=test, import_id=import_id))


@click.command(help="Run Plan Attributes Import from CMS.gov")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
def plan_attributes(test: bool):
    """Run the CMS plan-attribute importer."""
    _run(initiate_plan_attributes(test_mode=test))


@click.command(help="Run NPPES Import with Weekly updates")
def npi():
    """Run the weekly NPPES provider import."""
    _run(initiate_npi())


@click.command(help="Run Transparency in Coverage (PTG) Import")
@click.option("--toc-url", multiple=True, help="URL of a table-of-contents file to seed jobs (repeatable).")
@click.option(
    "--toc-list", type=click.Path(exists=True), help="Path to file containing TOC URLs (newline or JSON list)."
)
@click.option("--in-network-url", help="URL of a single in-network rates file.")
@click.option(
    "--in-network-urls", multiple=True, help="Complete explicit in-network rate URL set (repeatable; no truncation)."
)
@click.option("--allowed-url", help="URL of a single allowed-amounts file.")
@click.option("--provider-ref-url", help="URL of a provider-reference file.")
@click.option("--import-id", help="Override import id/date suffix for table names.")
@click.option("--source-key", help="Stable PTG2 payer/source key for independent current/previous publishing.")
@click.option("--import-month", help="Snapshot month for PTG2 imports (YYYY-MM-DD or YYYY-MM).")
@click.option("--max-files", type=int, help="Maximum discovered rate files to process.")
@click.option("--max-items", type=int, help="Maximum top-level rate items to parse per file.")
@click.option("--plan-id", multiple=True, help="Only process TOC structures containing this plan id (repeatable).")
@click.option(
    "--plan-name-contains",
    multiple=True,
    help="Only process TOC structures whose plan/sponsor/issuer text contains this value (repeatable).",
)
@click.option("--plan-market-type", multiple=True, help="Only process TOC structures with this market type.")
@click.option(
    "--file-url-contains",
    multiple=True,
    help="Only process discovered rate files whose URL or description contains this value (repeatable).",
)
@click.option(
    "--reuse-raw-artifacts/--no-reuse-raw-artifacts",
    default=True,
    help="Reuse retained PTG2 raw artifacts when server metadata or hashes prove they are unchanged.",
)
@click.option(
    "--keep-partial-artifacts/--cleanup-partial-artifacts",
    default=None,
    help="Keep partial PTG2 raw downloads on failure for resume/debug runs (env: HLTHPRT_PTG2_KEEP_PARTIAL_ARTIFACTS).",
)
@click.option(
    "--keep-artifacts-on-failure",
    is_flag=True,
    help="Alias for --keep-partial-artifacts to explicitly retain failed-download artifacts for reruns.",
)
@click.option(
    "--_full-rebuild-token",
    "_full_rebuild_token",
    hidden=True,
)
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
def ptg(**options):
    """Run a filtered Transparency in Coverage import."""
    if options.pop("_full_rebuild_token", None) is not None:
        raise click.UsageError("controlled PTG rebuilds must be requested through import control")
    if options.pop("keep_artifacts_on_failure", False):
        options["keep_partial_artifacts"] = True
    options["test_mode"] = options.pop("test")
    for source_name, target_name in (
        ("toc_url", "toc_urls"),
        ("plan_id", "plan_ids"),
        ("plan_market_type", "plan_market_types"),
    ):
        options[target_name] = list(options.pop(source_name))
    if "in_network_urls" in options:
        options["in_network_urls"] = list(options["in_network_urls"] or ()) or None
    options["plan_name_contains"] = list(options["plan_name_contains"])
    options["file_url_contains"] = list(options["file_url_contains"])
    _run(initiate_ptg(**options))


@click.command(help="Audit and activate one validated strict-V3 PTG candidate")
@click.option(
    "--candidate-run-id",
    required=True,
    help="Public PTG candidate import run id.",
)
@click.option("--snapshot-id", help="Optional snapshot id corroboration.")
@click.option("--import-id", help="Optional PTG import id corroboration.")
@click.option(
    "--candidate-audit-mode",
    type=click.Choice(("audit_and_activate", "audit_only")),
    default="audit_and_activate",
    show_default=True,
    help="Audit and activate by default, or retain an inactive attested candidate.",
)
def ptg_candidate_audit(
    candidate_run_id: str,
    snapshot_id: str | None,
    import_id: str | None,
    candidate_audit_mode: str,
):
    """Run the release audit that can activate one strict V3 candidate."""

    audit_parameters_by_name = {
        "candidate_run_id": candidate_run_id,
        "snapshot_id": snapshot_id,
        "import_id": import_id,
    }
    if candidate_audit_mode == "audit_only":
        audit_parameters_by_name["candidate_audit_mode"] = candidate_audit_mode
    _run(initiate_ptg_candidate_audit(**audit_parameters_by_name))


@click.command(help="Run NUCC Taxonomy Import")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
def nucc(test: bool):
    """Run the NUCC taxonomy importer."""
    _run(initiate_nucc(test_mode=test))


@click.command(help="Run CMS official RC/POS code-set import")
@click.option("--test", is_flag=True, help="Import a small official-code sample for a quick smoke run.")
def code_sets(test: bool):
    """Run the CMS reference code-set importer."""
    _run(initiate_code_sets(test_mode=test))


@click.command(help="Run CMS MS-DRG reference import")
@click.option("--test", is_flag=True, help="Import a small MS-DRG sample for a quick smoke run.")
@click.option(
    "--include-relationships/--skip-relationships",
    default=True,
    help="Load MS-DRG to ICD-10-CM/PCS relationship indexes.",
)
@click.option("--relationship-page-limit", type=int, help="Limit ICD-10 index pages for controlled partial runs.")
@click.option("--concurrency", type=int, help="Maximum concurrent CMS manual index page downloads.")
@click.option("--source-url", help="Override CMS MS-DRG landing page URL.")
@click.option("--manual-toc-url", help="Override CMS MS-DRG definitions manual table-of-contents URL.")
@click.option("--import-id", help="Override staging suffix/import id.")
def ms_drg(
    test: bool,
    include_relationships: bool,
    relationship_page_limit: int | None,
    concurrency: int | None,
    source_url: str | None,
    manual_toc_url: str | None,
    import_id: str | None,
):
    """Run the CMS MS-DRG reference importer."""
    _run(
        initiate_ms_drg(
            test_mode=test,
            include_relationships=include_relationships,
            relationship_page_limit=relationship_page_limit,
            concurrency=concurrency,
            source_url=source_url,
            manual_toc_url=manual_toc_url,
            import_id=import_id,
        )
    )


@click.command(help="Run clinical condition/treatment reference import")
@click.option("--test", is_flag=True, help="Import a small official-code sample for a quick smoke run.")
@click.option("--import-id", help="Override import id/date suffix for table names.")
@click.option("--sources", help="Comma-separated sources: icd10cm,mesh,rxnorm,snomed,medrt.")
@click.option("--artifact-root", help="Directory for retained terminology source artifacts.")
@click.option("--force-download", is_flag=True, help="Redownload source artifacts even when retained files exist.")
def clinical_reference(
    test: bool, import_id: str | None, sources: str | None, artifact_root: str | None, force_download: bool
):
    """Import configured clinical terminology reference sources."""
    _run(
        initiate_clinical_reference(
            test_mode=test,
            import_id=import_id,
            sources=sources,
            artifact_root=artifact_root,
            force_download=force_download,
        )
    )


@click.command(help="Run terminology synonym/crosswalk materialization import")
@click.option("--test", is_flag=True, help="Build from a staged test import id.")
@click.option("--import-id", help="Override import id/date suffix for staging.")
def terminology_synonyms(test: bool, import_id: str | None):
    """Materialize terminology synonym and crosswalk indexes."""
    _run(initiate_terminology_synonyms(test_mode=test, import_id=import_id))


@click.command(help="Run CMS claims pricing import")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
@click.option("--import-id", help="Override import id/date suffix for table names.")
def claims_pricing(test: bool, import_id: str | None):
    """Run the CMS claims-pricing importer."""
    _run(initiate_claims_pricing(test_mode=test, import_id=import_id))


@click.command(help="Run CMS procedures claims import")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
@click.option("--import-id", help="Override import id/date suffix for table names.")
def claims_procedures(test: bool, import_id: str | None):
    """Run the CMS claims-procedure importer."""
    _run(initiate_claims_pricing(test_mode=test, import_id=import_id))


@click.command(help="Finish CMS claims pricing import for a queued run id")
@click.option("--import-id", required=True, help="Import id/date suffix used for staging tables.")
@click.option("--run-id", required=True, help="Run id emitted by `start claims-pricing`.")
@click.option("--test", is_flag=True, help="Use test DB suffix when finalizing.")
@click.option("--manifest-path", help="Optional manifest path override.")
def claims_pricing_end(import_id: str, run_id: str, test: bool, manifest_path: str | None):
    """Finalize one queued claims-pricing import."""
    _run(
        finish_claims_pricing(
            import_id=import_id,
            run_id=run_id,
            test_mode=test,
            manifest_path=manifest_path,
        )
    )


@click.command(help="Run CMS Part D drug claims import")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
@click.option("--import-id", help="Override import id/date suffix for table names.")
def drug_claims(test: bool, import_id: str | None):
    """Run the CMS Part D claims importer."""
    _run(initiate_drug_claims(test_mode=test, import_id=import_id))


@click.command(help="Finish CMS Part D drug claims import for a queued run id")
@click.option("--import-id", required=True, help="Import id/date suffix used for staging tables.")
@click.option("--run-id", required=True, help="Run id emitted by `start drug-claims`.")
@click.option("--test", is_flag=True, help="Use test DB suffix when finalizing.")
@click.option("--manifest-path", help="Optional manifest path override.")
def drug_claims_end(import_id: str, run_id: str, test: bool, manifest_path: str | None):
    """Finalize one queued Part D claims import."""
    _run(
        finish_drug_claims(
            import_id=import_id,
            run_id=run_id,
            test_mode=test,
            manifest_path=manifest_path,
        )
    )


@click.command(help="Run provider quality import (QPP + SVI + claims-derived quality model)")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
@click.option("--import-id", help="Override import id/date suffix for table names.")
def provider_quality(test: bool, import_id: str | None):
    """Run the provider-quality importer."""
    _run(initiate_provider_quality(test_mode=test, import_id=import_id))


@click.command(help="Run provider enrichment import (PECOS + Medicare enrollment)")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
def provider_enrichment(test: bool):
    """Run the provider-enrichment importer."""
    _run(initiate_provider_enrichment(test_mode=test))


@click.command(help="Run payer Provider Directory FHIR source/catalog/resource import")
@click.option("--test", is_flag=True, help="Use a tiny built-in source fixture for a quick smoke run.")
@click.option("--seed-db-path", help="Path to provider-directory-db SQLite seed file.")
@click.option("--seed-db-url", help="URL for provider-directory-db SQLite seed file.")
@click.option(
    "--retest-results-path", help="Path to provider-directory-db retest_results.json supplemental source file."
)
@click.option(
    "--retest-results-url", help="URL for provider-directory-db retest_results.json supplemental source file."
)
@click.option("--credential-config-file", help="Path to secret-backed Provider Directory credentials JSON file.")
@click.option("--run-id", help="Existing Provider Directory FHIR run id to scope artifact publishing.")
@click.option("--retry-of-run-id", help="Immediate failed run whose exact census checkpoint is resumed.")
@click.option(
    "--pagination-root-run-id",
    "provider_directory_pagination_root_run_id",
    help="Immutable acquisition root shared by an exact census retry.",
)
@click.option(
    "--restart-expired-current-census-slice/--no-restart-expired-current-census-slice",
    default=True,
    show_default=True,
    help=(
        "Allow a direct current-census retry to reset one expired resource "
        "slice; disable after that reset for a guarded continuation."
    ),
)
@click.option(
    "--acquisition-strategy",
    "provider_directory_acquisition_strategy",
    type=click.Choice(provider_directory_acquisition_strategy_values()),
    default="configured",
    show_default=True,
    help="Select configured acquisition or a manual cutoff-bounded current-version census.",
)
@click.option(
    "--census-cutoff",
    "provider_directory_census_cutoff",
    help=(
        "Timezone-aware exclusive _lastUpdated upper bound for a manual "
        "current-version census; this does not create a historical snapshot."
    ),
)
@click.option(
    "--source-id",
    multiple=True,
    help="Provider Directory source id to scope artifact publishing. Can be passed more than once.",
)
@click.option("--limit", type=int, help="Maximum seed sources to process.")
@click.option("--source-query", help="Case-insensitive org/plan substring filter for the seed database.")
@click.option(
    "--refresh-preset",
    type=click.Choice(PROVIDER_DIRECTORY_REFRESH_PRESETS, case_sensitive=False),
    help="Named Provider Directory refresh defaults, e.g. monthly-full for scheduled full resource imports.",
)
@click.option(
    "--include-supplemental-catalogs/--no-include-supplemental-catalogs",
    default=None,
    help="Include payer-specific supplemental Provider Directory catalog pages. Defaults on for monthly-full.",
)
@click.option("--seed-only", is_flag=True, help="Load source rows without probing endpoints.")
@click.option("--no-probe", is_flag=True, help="Skip CapabilityStatement probes.")
@click.option(
    "--import-resources",
    is_flag=True,
    default=None,
    help="Fetch resources from importable FHIR endpoints.",
)
@click.option(
    "--uhc-catalog-set-sha256",
    help="Require this exact current catalog when importing the UHC source.",
)
@click.option("--cms-npd-rollback-vector-sha256", help="Replay one previously published retained CMS release vector.")
@click.option("--cms-npd-rollback-root-run-id", help="Stable root run id when retrying the same CMS rollback.")
@click.option(
    "--cms-npd-retained-operation",
    type=click.Choice(("baseline", "rollback")),
    help="Select an approved retained CMS baseline or rollback.",
)
@click.option("--cms-npd-retained-vector-sha256", help="Exact approved retained CMS release vector.")
@click.option("--cms-npd-retained-receipt-sha256", help="SHA-256 of the approved complete retained CMS receipt bytes.")
@click.option(
    "--dataset-rehydrate-only",
    is_flag=True,
    help="Rebuild typed rows from one retained current dataset without network calls.",
)
@click.option("--rehydrate-dataset-id", help="Exact current immutable dataset id to rehydrate.")
@click.option("--rehydrate-acquisition-root-run-id", help="Exact acquisition root run id recorded by the dataset.")
@click.option(
    "--rehydrate-resource", multiple=True, help="Typed resource to rehydrate; defaults to the dataset profile."
)
@click.option("--rehydrate-batch-size", type=int, help="Retained payload rows per transactional rehydration batch.")
@click.option(
    "--canonical-backfill-only",
    is_flag=True,
    help="Populate canonical resource/source-edge tables from existing Provider Directory resource rows.",
)
@click.option(
    "--contact-backfill-only",
    is_flag=True,
    help="Populate canonical phone/fax columns from existing Provider Directory Location rows.",
)
@click.option(
    "--dataset-followup-only",
    is_flag=True,
    help="Emit the exact current source publication follow-up without acquiring or publishing data.",
)
@click.option(
    "--publish-artifacts-only",
    is_flag=True,
    help="Publish Provider Directory contact and address archive artifacts without fetching FHIR resources.",
)
@click.option(
    "--full-address-artifact-rebuild",
    is_flag=True,
    help=(
        "Rebuild every alias-bearing address serving artifact from the exact "
        "global dataset fence; requires publish-artifacts-only and no source scope."
    ),
)
@click.option(
    "--publish-artifacts-targets",
    help="Comma-separated Provider Directory artifact stages to publish; defaults to all stages.",
)
@click.option(
    "--publish-corroboration/--no-publish-corroboration",
    default=None,
    help=(
        "Rebuild the expensive Provider Directory/PTG corroboration relation during artifact publishing. "
        "Defaults off unless HLTHPRT_PROVIDER_DIRECTORY_PUBLISH_CORROBORATION is enabled."
    ),
)
@click.option(
    "--full-refresh/--sample-refresh",
    default=None,
    help="Default to unbounded resource/page scanning for full Provider Directory refreshes.",
)
@click.option(
    "--stale-cleanup/--no-stale-cleanup",
    default=False,
    help="Delete rows absent from a completed source/resource scan. Disabled unless explicitly requested.",
)
@click.option(
    "--publish-artifacts/--no-publish-artifacts",
    default=None,
    help="Refresh derived Provider Directory address/search artifacts. Defaults on only for full default resource imports.",
)
@click.option(
    "--publish-after-acquisition/--no-publish-after-acquisition",
    default=False,
    help="Publish the accumulated typed dataset only after checkpointed acquisition completes.",
)
@click.option(
    "--open-only/--include-credentialed",
    default=True,
    show_default=True,
    help=(
        "Limit resource fetches to sources marked open/none or passing unauthenticated metadata probe "
        "unless explicitly including credentialed endpoints."
    ),
)
@click.option(
    "--include-auth-required", is_flag=True, help="Attempt resources from seed rows last marked auth_required."
)
@click.option(
    "--resources",
    help="Resources to fetch as comma-separated text or a JSON array. Defaults to the full supported resource set.",
)
@click.option("--resource-limit", type=int, help="Rows per source/resource to retain.")
@click.option(
    "--resource-deadline-seconds", type=int, help="Maximum seconds to spend fetching one regular resource endpoint."
)
@click.option(
    "--linked-resource-limit", type=int, help="Referenced FHIR resources per source to fetch after paged resources."
)
@click.option(
    "--linked-resource-deadline-seconds",
    type=int,
    help="Maximum seconds to spend fetching linked resources per source.",
)
@click.option("--page-limit", type=int, help="Maximum FHIR pages per source/resource.")
@click.option("--page-count", type=int, help="FHIR _count page size.")
@click.option(
    "--stream-batch-size",
    type=int,
    help="Rows per streaming upsert batch. Use 0 to retain rows and upsert after each resource scan.",
)
@click.option(
    "--defer-typed-materialization/--no-defer-typed-materialization",
    default=False,
    help=(
        "Retain checkpointed endpoint rows and proof first; defer typed, canonical, "
        "and source-edge materialization to the exact rehydration/publish path."
    ),
)
@click.option(
    "--bulk-export/--no-bulk-export",
    default=None,
    help="Try FHIR Bulk Data $export for resource reads when the payer supports it; fallback to paginated reads when unsupported.",
)
@click.option("--source-concurrency", type=int, help="Concurrent source resource imports.")
@click.option(
    "--resource-scan-concurrency",
    type=click.IntRange(1, 3),
    help="Concurrent independent resource cursors for eligible imports.",
)
@click.option("--concurrency", type=int, help="Concurrent source metadata probes.")
@click.option("--timeout", type=int, help="Per-request timeout in seconds.")
@click.pass_context
def provider_directory_fhir(command_context, **options):
    """Run a configured Provider Directory FHIR refresh under its issued launcher."""
    options["test_mode"] = options.pop("test")
    source_ids = options.pop("source_id")
    options["source_ids"] = list(source_ids) if source_ids else None
    options["probe"] = not options.pop("no_probe")
    options["rehydrate_resources"] = list(options.pop("rehydrate_resource"))
    operation_runner = (
        command_context.obj.get("provider_directory_operation_runner")
        if isinstance(command_context.obj, dict)
        else None
    )
    if operation_runner is None:
        operation = initiate_provider_directory_fhir(**options)
    else:
        if not callable(operation_runner):
            raise click.ClickException("provider_directory_operation_runner must be callable")
        operation = operation_runner(initiate_provider_directory_fhir, options)
    _run(operation)


@click.command(help="Backfill one fixed-size Provider Directory dataset receipt")
@click.option(
    "--dataset-id",
    required=True,
    help="Exact finalized dataset id to lock, stream-validate, and seal.",
)
def provider_directory_admission_backfill(dataset_id: str):
    """Revalidate and seal one legacy row in one database transaction."""

    click.echo(
        json.dumps(
            _run(backfill_provider_directory_admission_seal(dataset_id)),
            sort_keys=True,
        )
    )


@click.command(help="Validate or store one compact Provider Directory selection receipt")
@click.option(
    "--dataset-id",
    required=True,
    help="Exact current published dataset id to validate.",
)
@click.option(
    "--apply",
    is_flag=True,
    help="Store the validated receipt; omitted is read-only.",
)
def provider_directory_selection_receipt_backfill(
    dataset_id: str,
    apply: bool,
):
    """Validate one bounded receipt, then optionally store it."""

    click.echo(
        json.dumps(
            _run(
                backfill_provider_directory_selection_receipt(
                    dataset_id,
                    apply=apply,
                )
            ),
            sort_keys=True,
        )
    )


@click.command(help="Finish provider quality import for a queued run id")
@click.option("--import-id", required=True, help="Import id/date suffix used for staging tables.")
@click.option("--run-id", required=True, help="Run id emitted by `start provider-quality`.")
@click.option("--test", is_flag=True, help="Use test DB suffix when finalizing.")
@click.option("--manifest-path", help="Optional manifest path override.")
def provider_quality_end(import_id: str, run_id: str, test: bool, manifest_path: str | None):
    """Finalize one queued provider-quality import."""
    _run(
        finish_provider_quality(
            import_id=import_id,
            run_id=run_id,
            test_mode=test,
            manifest_path=manifest_path,
        )
    )


@click.command(help="Run CMS Part D formulary + pharmacy network import (quarterly-first)")
@click.option("--test", is_flag=True, help="Process a smaller subset for a quick smoke run.")
@click.option("--import-id", help="Override import id/date suffix for table names.")
def partd_formulary_network(test: bool, import_id: str | None):
    """Run the Part D formulary and pharmacy-network importer."""
    _run(initiate_partd_formulary_network(test_mode=test, import_id=import_id))


@click.command(help="Run state board pharmacy license import (NPI-first canonical)")
@click.option("--test", is_flag=True, help="Process a smaller synthetic subset for a quick smoke run.")
@click.option("--import-id", help="Override import id/date suffix for table names.")
def pharmacy_license(test: bool, import_id: str | None):
    """Run the state pharmacy-license importer."""
    _run(initiate_pharmacy_license(test_mode=test, import_id=import_id))


@click.command(help="Run CDC PLACES ZCTA import (latest year only)")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
def places_zcta(test: bool):
    """Run the CDC PLACES ZCTA importer."""
    _run(initiate_places_zcta(test_mode=test))


@click.command(help="Run LEHD/LODES workplace aggregate import")
@click.option("--test", is_flag=True, help="Process a small subset of states for a quick smoke run.")
def lodes(test: bool):
    """Run the LEHD workplace aggregate importer."""
    _run(initiate_lodes(test_mode=test))


@click.command(help="Run CMS Medicare Enrollment Dashboard import")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
def medicare_enrollment(test: bool):
    """Run the CMS Medicare enrollment importer."""
    _run(initiate_medicare_enrollment(test_mode=test))


@click.command(help="Run CMS Doctors and Clinicians import")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
@click.option(
    "--retained-source-manifest",
    type=click.Path(exists=True, dir_okay=False, readable=True),
    help="Replay retained bytes using their original closed source manifest.",
)
def cms_doctors(test: bool, retained_source_manifest: str | None = None):
    """Run the CMS Doctors and Clinicians importer."""
    options = {"retained_source_manifest": retained_source_manifest} if retained_source_manifest is not None else {}
    _run(initiate_cms_doctors(test_mode=test, **options))


@click.command(help="Run CMS National Provider Directory typed import")
def cms_npd():
    """Queue the CMS National Provider Directory importer."""
    _run(initiate_cms_npd())


@click.command(help="Run Facility Anchors import (HRSA FQHCs + CMS Hospitals)")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
def facility_anchors(test: bool):
    """Run the facility-anchor importer."""
    _run(initiate_facility_anchors(test_mode=test))


@click.command(help="Check and import CMS Care Compare star ratings and clinical outcomes")
@click.option("--test", is_flag=True, help="Process a small sample of rows for a smoke run.")
@click.option("--force", is_flag=True, help="Re-download and publish even when CMS catalog metadata is unchanged.")
@click.option("--check-only", is_flag=True, help="Check CMS catalog freshness without downloading or publishing.")
def cms_star_ratings_command(test: bool, force: bool, check_only: bool):
    """Run the CMS Care Compare star ratings & clinical outcomes importer."""
    _run(initiate_cms_star_ratings(test_mode=test, force_reimport=force, check_only=check_only))


@click.command(help="Refresh hospital-price to CMS Care Compare CCN crosswalk links without re-downloading CSVs")
def cms_star_ratings_relink_command():
    """Recompute hospital_price -> Care Compare CCN links."""
    from db.models import db as _db
    from process.ext.utils import my_init_db as _init_db

    async def _do_relink():
        await _init_db(_db)
        schema = os.getenv("HLTHPRT_DB_SCHEMA") or os.getenv("DB_SCHEMA") or "mrf"
        return await refresh_hospital_price_care_compare_links(_db, schema)

    _run(_do_relink())


@click.command(help="Run Pharmacy Economics import (SDUD + NADAC + FUL margins)")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
def pharmacy_economics(test: bool):
    """Run the pharmacy-economics importer."""
    _run(initiate_pharmacy_economics(test_mode=test))


@click.command(help="Run unified entity-address materialization import")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
@click.option("--limit-per-source", type=int, help="Limit rows per source for bounded smoke or pilot runs.")
@click.option(
    "--publish/--no-publish",
    default=None,
    help="Publish staged output; defaults to false in test mode and true otherwise.",
)
@click.option(
    "--refresh-mode",
    type=click.Choice(["full", "provider-directory-partial"], case_sensitive=False),
    default="full",
    show_default=True,
    help=(
        "full rebuilds all address-bearing sources; "
        "provider-directory-partial rebuilds changed Provider Directory serving rows via replacement-table publish."
    ),
)
@click.option(
    "--serving-only-refresh/--full-refresh-support",
    default=None,
    help="Publish only the denormalized serving table and leave support tables unchanged.",
)
@click.option(
    "--reuse-stage/--fresh-stage",
    default=None,
    help="Reuse an existing materialized entity-address stage table for the current import id.",
)
@click.option(
    "--reuse-raw-stage/--reload-raw-stage",
    default=None,
    help="Reuse the current import-date raw stage after validating its address generation.",
)
@click.option(
    "--keep-raw-stage/--drop-raw-stage",
    default=None,
    help="Retain the raw entity-address stage table after materialization for retry or inspection.",
)
@click.option("--provider-directory-run-id", help="Provider Directory FHIR run id to scope provider-directory-partial.")
@click.option(
    "--provider-directory-source-id",
    multiple=True,
    help="Provider Directory source id to scope provider-directory-partial. Can be passed more than once.",
)
@click.option(
    "--provider-directory-dataset-id",
    help="Exact current dataset required for one source-scoped provider-directory-partial refresh.",
)
@click.option(
    "--provider-directory-partial-scope",
    type=click.Choice(["latest-run", "all"], case_sensitive=False),
    help="Default provider-directory-partial scope; latest-run avoids unscoped full-source refreshes.",
)
@click.option(
    "--provider-directory-source-batch-size",
    type=int,
    help="Provider Directory source IDs per partial-refresh load unit; use 0 to disable source batching.",
)
def entity_address_unified(**options):
    """Materialize the unified entity-address dataset."""
    options["test_mode"] = options.pop("test")
    options["provider_directory_source_ids"] = list(options.pop("provider_directory_source_id"))
    for optional_key in ("reuse_stage", "reuse_raw_stage", "keep_raw_stage", "provider_directory_dataset_id"):
        if options[optional_key] is None:
            options.pop(optional_key)
    _run(initiate_entity_address_unified(**options))


@click.command(help="Run OpenAddresses US geocode cache refresh and address archive backfill")
@click.option("--test", is_flag=True, help="Process a small OpenAddresses subset for a quick smoke run.")
@click.option(
    "--backfill-only", is_flag=True, help="Backfill archive coordinates from the existing local OpenAddresses cache."
)
@click.option(
    "--load-only", is_flag=True, help="Load OpenAddresses data into the stage table without publish/backfill."
)
@click.option("--publish-only", is_flag=True, help="Publish/backfill from an existing OpenAddresses stage table.")
@click.option("--resume-stage", is_flag=True, help="Reuse an existing stage table instead of dropping it before load.")
@click.option("--import-id", help="Override import id/date suffix for OpenAddresses stage tables.")
@click.option(
    "--local-file", "local_files", multiple=True, help="Local GeoJSON/GeoJSON.gz source file; may be repeated."
)
@click.option("--batch-size", type=int, help="Rows per OpenAddresses flush batch.")
@click.option("--source-concurrency", type=int, help="Number of OpenAddresses source files to load concurrently.")
@click.option("--max-files", type=int, help="Maximum OpenAddresses remote sources to process.")
@click.option("--start-index", type=int, help="One-based remote source index to start from.")
@click.option("--end-index", type=int, help="One-based remote source index to stop at.")
@click.option("--start-source", help="Remote source path to start from, such as us/ca/city.")
@click.option("--min-rows", type=int, help="Minimum staged rows required before publish in non-test mode.")
@click.option("--test-file-limit", type=int, help="Remote source file limit in test mode.")
@click.option("--test-row-limit", type=int, help="Rows per source file in test mode.")
@click.option("--backfill-state-code", help="State code for archive backfill sharding.")
@click.option("--backfill-zip-prefix", help="ZIP prefix for archive backfill sharding.")
@click.option("--backfill-concurrency", type=int, help="Number of archive backfill shards to process concurrently.")
@click.option("--backfill-zip-prefix-length", type=int, help="ZIP prefix length for automatic archive backfill shards.")
@click.option("--backfill-match-modes", help="Comma-separated archive backfill phases: exact,fuzzy,relaxed.")
@click.option(
    "--sharded-backfill/--no-sharded-backfill",
    default=True,
    show_default=True,
    help="Shard archive coordinate backfill by state and ZIP prefix.",
)
@click.option(
    "--zip-restore-concurrency", type=int, help="Number of OpenAddresses ZIP restore shards to process concurrently."
)
@click.option("--zip-restore-shards", type=int, help="Number of OpenAddresses ZIP recovery buckets to stage.")
def openaddresses(**options):
    """Refresh the US OpenAddresses cache and archive coordinates."""
    options["test_mode"] = options.pop("test")
    _run(initiate_openaddresses(**options))


@click.command(help="Run one-time legacy address archive to canonical v2 migration")
@click.option("--dry-run", is_flag=True, help="Compute counts and verification queries without writing.")
@click.option("--legacy-table", default="address_archive", show_default=True, help="Legacy archive table name.")
@click.option("--archive-table", default="address_archive_v2", show_default=True, help="Canonical archive table name.")
@click.option(
    "--work-mem", default="512MB", show_default=True, help="PostgreSQL work_mem for the migration transaction."
)
@click.option(
    "--timeout", default="30min", show_default=True, help="PostgreSQL statement_timeout for migration statements."
)
@click.option(
    "--sample-limit", type=int, default=20, show_default=True, help="Sample rows retained in migration metrics."
)
@click.option("--enqueue", is_flag=True, help="Enqueue the migration on arq:AddressArchive instead of running inline.")
@click.option("--test", is_flag=True, help="Pass test mode through the controlled importer payload.")
def address_archive_v2_migrate(
    dry_run: bool,
    legacy_table: str,
    archive_table: str,
    work_mem: str,
    timeout: str,
    sample_limit: int,
    enqueue: bool,
    test: bool,
):
    """Migrate the legacy address archive to the canonical v2 schema."""
    _run(
        initiate_address_archive_migration(
            dry_run=dry_run,
            legacy_table=legacy_table,
            archive_table=archive_table,
            work_mem=work_mem,
            timeout=timeout,
            sample_limit=sample_limit,
            enqueue=enqueue,
            test_mode=test,
        )
    )


@click.command(help="Render deterministic formatted addresses into the archive")
@click.option(
    "--batch-size",
    type=click.IntRange(1, 100_000),
    default=10_000,
    show_default=True,
)
@click.option("--enqueue", is_flag=True, help="Enqueue on arq:AddressArchive.")
def address_formatted_address(batch_size: int, enqueue: bool):
    """Materialize versioned address display labels offline."""
    result = _run(
        run_address_formatted_address_command(
            batch_size=batch_size,
            enqueue=enqueue,
        )
    )
    if result is not None:
        click.echo(json.dumps(result, sort_keys=True, default=str))


@click.command(help="Discover or apply reviewed address aliases")
@click.option(
    "--alias-kind",
    type=click.Choice(
        ["numeric_grid_direction_v1", "evidence_gated_address_match_v1"],
        case_sensitive=True,
    ),
    default="numeric_grid_direction_v1",
    show_default=True,
)
@click.option(
    "--mode",
    type=click.Choice(["off", "shadow", "apply"], case_sensitive=False),
    default="off",
    show_default=True,
)
@click.option("--state-code", help="Optional two-letter pilot state scope.")
@click.option("--zip-prefix", help="Optional one-to-five digit pilot ZIP prefix.")
@click.option("--alias-run-id", help="Sealed shadow run UUID required by apply.")
@click.option(
    "--expected-candidate-sha256",
    help="Exact sealed candidate digest required by apply.",
)
@click.option("--reviewed-by", help="Operator identity recorded by apply.")
@click.option("--sample-limit", type=int, default=20, show_default=True)
@click.option("--timeout", default="10min", show_default=True)
@click.option("--enqueue", is_flag=True, help="Enqueue on arq:AddressArchive.")
def address_numeric_grid_alias(**option_values_by_name):
    """Run the reviewed address alias workflow."""
    result = _run(
        initiate_address_numeric_grid_alias(
            **option_values_by_name,
        )
    )
    if result is not None:
        click.echo(json.dumps(result, sort_keys=True, default=str))


@click.command(help="Backfill strict source evidence for one alias shadow")
@click.option("--alias-run-id", required=True, help="Sealed shadow run UUID.")
@click.option(
    "--expected-candidate-sha256",
    required=True,
    help="Exact sealed candidate digest.",
)
@click.option("--reviewed-by", required=True, help="Operator identity for the backfill.")
@click.option(
    "--max-targets",
    type=click.IntRange(1, 10_000),
    default=256,
    show_default=True,
)
@click.option("--timeout", default="10min", show_default=True)
@click.option("--enqueue", is_flag=True, help="Enqueue on arq:AddressArchive.")
def address_strict_source_backfill(
    alias_run_id: str,
    expected_candidate_sha256: str,
    reviewed_by: str,
    max_targets: int,
    timeout: str,
    enqueue: bool,
):
    """Attest exact source evidence for reviewed numeric-grid targets."""
    result = _run(
        run_address_strict_source_backfill_command(
            alias_run_id=alias_run_id,
            expected_candidate_sha256=expected_candidate_sha256,
            reviewed_by=reviewed_by,
            max_targets=max_targets,
            timeout=timeout,
            enqueue=enqueue,
        )
    )
    if result is not None:
        click.echo(json.dumps(result, sort_keys=True, default=str))


@click.command(help="Revoke one exact active numeric-grid address alias")
@click.option(
    "--alias-kind",
    type=click.Choice(
        ["numeric_grid_direction_v1", "evidence_gated_address_match_v1"],
        case_sensitive=True,
    ),
    default="numeric_grid_direction_v1",
    show_default=True,
)
@click.option("--source-address-key", required=True)
@click.option("--expected-target-address-key", required=True)
@click.option("--reason", required=True)
@click.option("--reviewed-by", required=True)
@click.option("--timeout", default="30s", show_default=True)
@click.option("--enqueue", is_flag=True, help="Enqueue on arq:AddressArchive.")
def address_numeric_grid_alias_revoke(
    source_address_key: str,
    expected_target_address_key: str,
    reason: str,
    reviewed_by: str,
    timeout: str,
    enqueue: bool,
    alias_kind: str,
):
    """Revoke an active alias without permitting un-revoke."""
    result = _run(
        run_address_alias_revoke_command(
            source_address_key=source_address_key,
            expected_target_address_key=expected_target_address_key,
            reason=reason,
            reviewed_by=reviewed_by,
            timeout=timeout,
            enqueue=enqueue,
            alias_kind=alias_kind,
        )
    )
    if result is not None:
        click.echo(json.dumps(result, sort_keys=True, default=str))


@click.command(help="Run lightweight MRF payer/source discovery catalog import")
@click.option("--provider", help="Provider list: all or master-list.")
@click.option("--limit", type=int, help="Maximum deduped source candidates to process.")
@click.option("--source-entity-types", help="Comma-separated payer entity types to seed/check/crawl, for example tpa.")
@click.option("--source-payer-query", help="Case-insensitive payer-name substring for seed/check/crawl.")
@click.option("--dry-run", is_flag=True, help="Collect and dedupe candidates without writing catalog tables.")
@click.option("--check-urls", is_flag=True, help="Run lightweight HEAD checks for discovered URLs.")
@click.option("--crawl", is_flag=True, help="Fetch and parse TOC/index metadata only; never download full rate bodies.")
@click.option(
    "--probe-files", is_flag=True, help="Run HEAD probes for stored MRF body files and cache size/ETag/Last-Modified."
)
@click.option("--file-probe-limit", type=int, help="Maximum stored MRF body-file URLs to probe.")
@click.option("--file-probe-types", help="Comma-separated file types to probe. Defaults to in-network,allowed-amounts.")
@click.option(
    "--file-probe-entity-types", help="Comma-separated payer entity types to probe, for example tpa or network/tpa."
)
@click.option("--file-probe-payer-query", help="Case-insensitive payer-name substring for file probes.")
@click.option("--max-toc-bytes", type=int, help="Maximum TOC/index response bytes to fetch during discovery.")
@click.option(
    "--concurrency", type=int, default=None, help="Maximum concurrent URL checks/TOC fetches. Defaults to 10."
)
@click.option("--crawl-target-limit", type=int, help="Maximum resolved TOC targets to crawl after platform expansion.")
@click.option(
    "--test", is_flag=True, help="Use the local curated master list sample and avoid external network checks."
)
def mrf_source_discovery_command(**options):
    """Discover, crawl, and synchronize configured MRF sources."""
    options["test_mode"] = options.pop("test")
    for field_name in (
        "file_probe_limit",
        "max_toc_bytes",
        "concurrency",
        "crawl_target_limit",
    ):
        options[field_name] = options[field_name] or None
    _run(initiate_mrf_source_discovery(**options))


@click.command(help="Refresh selected hospital price files or the complete registry")
@click.option(
    "--hospital-id",
    "hospital_ids",
    multiple=True,
    help="Stable hospital identifier to refresh; repeat for a selected batch.",
)
@click.option(
    "--all-hospitals",
    is_flag=True,
    help="Refresh every hospital in the checked-in registry.",
)
def hospital_prices(hospital_ids: tuple[str, ...], all_hospitals: bool):
    """Run a direct hospital-price refresh."""

    _run(
        initiate_hospital_prices(
            hospital_ids=hospital_ids or None,
            all_hospitals=all_hospitals,
        )
    )


@click.command(help="Finish CMS Part D formulary + pharmacy network import for a queued run id")
@click.option("--import-id", required=True, help="Import id/date suffix used for the run.")
@click.option("--run-id", required=True, help="Run id emitted by `start partd-formulary-network`.")
@click.option("--test", is_flag=True, help="Use test DB suffix when finalizing.")
@click.option("--manifest-path", help="Unused; kept for command signature consistency.")
def partd_formulary_network_end(import_id: str, run_id: str, test: bool, manifest_path: str | None):
    """Finalize one queued Part D formulary-network import."""
    _run(
        finish_partd_formulary_network(
            import_id=import_id,
            run_id=run_id,
            test_mode=test,
            manifest_path=manifest_path,
        )
    )


@click.command(help="Finish pharmacy-license import for a queued run id")
@click.option("--import-id", required=True, help="Import id/date suffix used for the run.")
@click.option("--run-id", required=True, help="Run id emitted by `start pharmacy-license`.")
@click.option("--test", is_flag=True, help="Use test DB suffix when finalizing.")
@click.option("--manifest-path", help="Unused; kept for command signature consistency.")
def pharmacy_license_end(import_id: str, run_id: str, test: bool, manifest_path: str | None):
    """Finalize one queued pharmacy-license import."""
    _run(
        finish_pharmacy_license(
            import_id=import_id,
            run_id=run_id,
            test_mode=test,
            manifest_path=manifest_path,
        )
    )


process_group.add_command(mrf)
process_group_end.add_command(mrf_end, "mrf")
process_group_end.add_command(claims_pricing_end, "claims-pricing")
process_group_end.add_command(claims_pricing_end, "claims-procedures")
process_group_end.add_command(drug_claims_end, "drug-claims")
process_group_end.add_command(provider_quality_end, "provider-quality")
process_group_end.add_command(partd_formulary_network_end, "partd-formulary-network")
process_group_end.add_command(pharmacy_license_end, "pharmacy-license")
process_group.add_command(plan_attributes)
process_group.add_command(npi)
process_group.add_command(ptg)
process_group.add_command(ptg_candidate_audit, name="ptg-candidate-audit")
process_group.add_command(claims_pricing, name="claims-pricing")
process_group.add_command(claims_procedures, name="claims-procedures")
process_group.add_command(drug_claims, name="drug-claims")
process_group.add_command(provider_quality, name="provider-quality")
process_group.add_command(provider_directory_fhir, name="provider-directory-fhir")
process_group.add_command(
    provider_directory_admission_backfill,
    name="provider-directory-admission-backfill",
)
process_group.add_command(
    provider_directory_selection_receipt_backfill,
    name="provider-directory-selection-receipt-backfill",
)
process_group.add_command(partd_formulary_network, name="partd-formulary-network")
process_group.add_command(pharmacy_license, name="pharmacy-license")
process_group.add_command(florida_mqa_profile, name="florida-mqa-profile")
process_group.add_command(massachusetts_borim_profile, name="massachusetts-borim-profile")
process_group.add_command(kentucky_kbml_profile, name="kentucky-kbml-profile")
process_group.add_command(tennessee_tdh_profile, name="tennessee-tdh-profile")
process_group.add_command(rhode_island_doh_profile, name="rhode-island-doh-profile")
process_group.add_command(new_york_nypp_profile, name="new-york-nypp-profile")
process_group.add_command(illinois_idfpr_profile, name="illinois-idfpr-profile")
process_group.add_command(texas_tmb_profile, name="texas-tmb-profile")
process_group.add_command(washington_doh_profile, name="washington-doh-profile")
process_group.add_command(connecticut_dcp_profile, name="connecticut-dcp-profile")
process_group.add_command(colorado_dora_profile, name="colorado-dora-profile")
process_group.add_command(virginia_bom_profile, name="virginia-bom-profile")
process_group.add_command(new_jersey_njhcp_profile, name="new-jersey-njhcp-profile")
process_group.add_command(maryland_mbp_profile, name="maryland-mbp-profile")
process_group.add_command(alabama_albme_profile, name="alabama-albme-profile")
process_group.add_command(delaware_dpr_profile, name="delaware-dpr-profile")
process_group.add_command(oregon_omb_profile, name="oregon-omb-profile")
process_group.add_command(kansas_ksbha_profile, name="kansas-ksbha-profile")
process_group.add_command(cms_order_referring_profile, name="cms-order-referring")
process_group.add_command(cms_open_payments_trials_profile, name="cms-open-payments-trials")
process_group.add_command(places_zcta, name="places-zcta")
process_group.add_command(provider_enrichment, name="provider-enrichment")
process_group.add_command(lodes, name="lodes")
process_group.add_command(medicare_enrollment, name="medicare-enrollment")
process_group.add_command(mrf_source_discovery_command, name="mrf-source-discovery")
process_group.add_command(hospital_prices, name="hospital-prices")
process_group.add_command(cms_doctors, name="cms-doctors")
process_group.add_command(cms_npd, name="cms-npd")
process_group.add_command(facility_anchors, name="facility-anchors")
process_group.add_command(cms_star_ratings_command, name="cms-star-ratings")
process_group.add_command(cms_star_ratings_relink_command, name="cms-star-ratings-relink")
process_group.add_command(pharmacy_economics, name="pharmacy-economics")
process_group.add_command(entity_address_unified, name="entity-address-unified")
process_group.add_command(openaddresses, name="openaddresses")
process_group.add_command(address_archive_v2_migrate, name="address-archive-v2-migrate")
process_group.add_command(address_formatted_address, name="address-formatted-address")
process_group.add_command(address_numeric_grid_alias, name="address-numeric-grid-alias")
process_group.add_command(
    address_strict_source_backfill,
    name="address-strict-source-backfill",
)
process_group.add_command(
    address_numeric_grid_alias_revoke,
    name="address-numeric-grid-alias-revoke",
)
process_group.add_command(geo_lookup, name="geo")
process_group.add_command(geo_census_lookup, name="geo-census")
process_group.add_command(nucc)
process_group.add_command(code_sets, name="code-sets")
process_group.add_command(ms_drg, name="ms-drg")
process_group.add_command(clinical_reference, name="clinical-reference")
process_group.add_command(terminology_synonyms, name="terminology-synonyms")

from process.registry_publication_worker import registry_publication_worker_command

process_group.add_command(registry_publication_worker_command, name="registry-publication-worker")


from process.registry_ptg_source_worker import registry_ptg_source_worker_command

process_group.add_command(registry_ptg_source_worker_command, name="registry-ptg-source-worker")


class RegistryPTGSource:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:RegistryPTGSource"
    job_timeout = 4200
    max_tries = 1
    burst = True
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


from process.registry_cms_source_worker import registry_cms_source_worker_command

process_group.add_command(registry_cms_source_worker_command, name="registry-cms-source-worker")


class RegistryCMSSource:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:RegistryCMSSource"
    job_timeout = 4200
    max_tries = 1
    burst = True
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


from process.registry_source_check import registry_source_check_command

process_group.add_command(registry_source_check_command, name="registry-source-check")


class RegistrySourceCheck:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:RegistrySourceCheck"
    job_timeout = 600
    max_tries = 1
    burst = True
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


from process.registry_fhir_catalog_worker import (
    fhir_catalog_sync_shutdown,
    fhir_catalog_sync_startup,
    registry_fhir_catalog_sync_command,
)

process_group.add_command(registry_fhir_catalog_sync_command, name="registry-fhir-catalog-sync")


class RegistryFHIRCatalogSync:
    functions = [control_single_job_start]
    on_startup = fhir_catalog_sync_startup
    on_shutdown = fhir_catalog_sync_shutdown
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:RegistryFHIRCatalogSync"
    job_timeout = None
    max_tries = 1
    burst = True
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job


from process.registry_aca_source_worker import registry_aca_source_worker_command

process_group.add_command(registry_aca_source_worker_command, name="registry-aca-source-worker")


class RegistryACASource:
    functions = [control_single_job_start]
    on_startup = db_startup
    max_jobs = 1
    queue_read_limit = 1
    queue_name = "arq:RegistryACASource"
    job_timeout = 4200
    max_tries = 1
    burst = True
    redis_settings = build_redis_settings()
    job_serializer = serialize_job
    job_deserializer = deserialize_job
