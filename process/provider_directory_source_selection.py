# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Source admission and bounded qualification for isolated acquisitions."""

import asyncio
import contextlib
import contextvars
import json
import posixpath
import ssl
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

from process import ameritas_directory_integration as ameritas_directory
from process import apn_namci_directory_integration as apn_namci_directory
from process import beam_directory_integration as beam_directory
from process import canopy_dental_directory_integration as canopy_dental_directory
from process import careplus_dental_directory_integration as careplus_dental_directory
from process import cec_vision_directory_integration as cec_vision_directory
from process import cofinity_directory_integration as cofinity_directory
from process import community_health_options_directory_integration as community_health_options_directory
from process import davis_vision_directory_integration as davis_vision_directory
from process import eyemed_directory_integration as eyemed_directory
from process import first_health_directory_integration as first_health_directory
from process import guardian_directory_integration as guardian_directory
from process import henry_ford_directory_integration as henry_ford_directory
from process import hps_directory_integration as hps_directory
from process import motivhealth_directory_integration as motivhealth_directory
from process import mpcn_directory_integration as mpcn_directory
from process import nomi_directory_integration as nomi_directory
from process import nysdoh_pnds_directory_integration as nysdoh_pnds_directory
from process import ohio_health_choice_directory_integration as ohio_health_choice_directory
from process import ohio_ppo_connect_directory_integration as ohio_ppo_connect_directory
from process import parkview_signature_care_directory_integration as parkview_signature_care_directory
from process import phpkc_directory_integration as phpkc_directory
from process import prime_health_services_directory_integration as prime_health_services_directory
from process import principal_directory_integration as principal_directory
from process import provider_directory_allcare as allcare
from process import provider_directory_alliant as alliant
from process import provider_directory_american_health_advantage as american_health_advantage
from process import provider_directory_bcbs_idaho as bcbs_idaho
from process import provider_directory_bcbs_la as bcbs_la
from process import provider_directory_bcbs_ma as bcbs_ma
from process import provider_directory_bcbs_mi as bcbs_mi
from process import provider_directory_bcbs_minnesota as bcbs_minnesota
from process import provider_directory_bcbs_nc as bcbs_nc
from process import provider_directory_bcbs_ne as bcbs_ne
from process import provider_directory_bcbs_ri as bcbs_ri
from process import provider_directory_blue_kc as blue_kc
from process import provider_directory_blue_shield_ca as blue_shield_ca
from process import provider_directory_capital_health_plan as capital_health_plan
from process import provider_directory_carefirst as carefirst
from process import provider_directory_caresource as caresource
from process import provider_directory_cascade as cascade
from process import provider_directory_centene as centene
from process import provider_directory_christus as christus
from process import provider_directory_communitycare_ok as communitycare_ok
from process import provider_directory_countycare as countycare
from process import provider_directory_empower as empower
from process import provider_directory_excellus as excellus
from process import provider_directory_excellus_partition as excellus_partition
from process import provider_directory_generic_source_policy as source_policy
from process import provider_directory_healthpartners as healthpartners
from process import provider_directory_highmark as highmark
from process import provider_directory_hmsa as hmsa
from process import provider_directory_humana as humana
from process import provider_directory_mclaren as mclaren
from process import provider_directory_medica as medica
from process import provider_directory_medmutual as medmutual
from process import provider_directory_mmm as mmm
from process import provider_directory_molina as molina
from process import provider_directory_network_health_wi as network_health_wi
from process import provider_directory_nhpri as nhpri
from process import provider_directory_paramount as paramount
from process import provider_directory_patrius_health as patrius_health
from process import provider_directory_premera as premera
from process import provider_directory_priority_health as priority_health
from process import provider_directory_providence_health_plan as providence_health_plan
from process import provider_directory_sentara_avmed as sentara_avmed
from process import provider_directory_subject_token_fhir as subject_token_fhir
from process import provider_directory_summacare as summacare
from process import provider_directory_trillium as trillium
from process import provider_directory_ucare as ucare
from process import provider_directory_univera as univera
from process import provider_directory_uphp as uphp
from process import provider_directory_upmc as upmc
from process import provider_directory_upmc_bulk as upmc_bulk
from process import sunlife_dental_directory_integration as sunlife_dental_directory
from process import superior_vision_directory_integration as superior_vision_directory
from process import three_rivers_preferred_directory_integration as three_rivers_preferred_directory
from process import trilogy_directory_integration as trilogy_directory
from process import trinity_health_michigan_directory_integration as trinity_health_michigan_directory
from process import truassure_dental_directory_integration as truassure_dental_directory
from process import uha_directory_integration as uha_directory
from process import united_concordia_dental_directory_integration as united_concordia_dental_directory
from process import unum_vision_directory_integration as unum_vision_directory
from process import valenz_health_directory_integration as valenz_health_directory
from process import vba_vision_directory_integration as vba_vision_directory
from process import vision_care_direct_directory_integration as vision_care_direct_directory
from process import vsp_directory_integration as vsp_directory
from process import willamette_dental_directory_integration as willamette_dental_directory
from process import zelis_directory_integration as zelis_directory
from process.clover_health_directory_integration import CLOVER_ADAPTERS
from process.provider_roster_directory_integration import ROSTER_ADAPTERS

QUALIFICATION_API_BASE = contextvars.ContextVar("provider_directory_qualification_api_base", default=None)
CREDENTIAL_REQUEST_LOCKS = contextvars.ContextVar("provider_directory_credential_request_locks", default=None)
CENSUS_REQUEST_DEFERRED_ERROR = "source_request_cooldown"
THE_HEALTH_PLAN_API_BASE = "https://gateway.1up.health/v1/thp/r4/public"
THE_HEALTH_PLAN_RESOURCES = (
    "InsurancePlan",
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
ESSENCE_HEALTHCARE_API_BASE = "https://data.healthlx.com:8004/LMRS"
FALLON_HEALTH_API_BASE = "https://gateway.1up.health/v1/fallon-health/r4/public"
VIVA_HEALTH_API_BASE = "https://gateway.1up.health/v1/viva/r4/public"
VNS_HEALTH_API_BASE = "https://api.vnshealthfhir.com/r4/public"
ZING_HEALTH_API_BASE = "https://gateway.1up.health/v1/zing/r4/public"
BCBS_CHECKPOINT_API_BASES = (
    alliant.API_BASE,
    allcare.API_BASE,
    bcbs_idaho.API_BASE,
    bcbs_la.API_BASE,
    bcbs_ma.API_BASE,
    bcbs_mi.API_BASE,
    bcbs_nc.API_BASE,
    blue_kc.API_BASE,
    blue_shield_ca.API_BASE,
    bcbs_ri.API_BASE,
    bcbs_ne.API_BASE,
    *capital_health_plan.API_BASES,
    *carefirst.API_BASES,
    "https://gateway.1up.health/v1/ahf/r4/public",
    cascade.API_BASE,
    centene.API_BASE,
    *communitycare_ok.API_BASES,
    countycare.API_BASE,
    empower.API_BASE,
    excellus.API_BASE,
    FALLON_HEALTH_API_BASE,
    "https://gateway.1up.health/v1/hamaspik/r4/public",
    "https://api.healthfirstfhir.com/r4/public",
    mclaren.API_BASE,
    medica.API_BASE,
    *mmm.API_BASES,
    priority_health.API_BASE,
    *subject_token_fhir.API_BASES,
    univera.API_BASE,
    "https://gateway.1up.health/v1/global/r4/public",
    THE_HEALTH_PLAN_API_BASE,
    "https://gateway.1up.health/v1/jhhp/r4/public-ma",
    "https://gateway.1up.health/v1/jhhp/r4/public-pp",
    VIVA_HEALTH_API_BASE,
    "https://gateway.1up.health/v1/mnscha/r4/public",
    "https://gateway.1up.health/v1/advanced/r4/public",
    VNS_HEALTH_API_BASE,
    ZING_HEALTH_API_BASE,
    "https://gateway.1up.health/v1/mcs/r4/public",
    "https://gateway.1up.health/v1/healthteam-advantage/r4/public",
    uphp.API_BASE,
    nhpri.API_BASE,
    american_health_advantage.API_BASE,
    patrius_health.API_BASE,
    providence_health_plan.API_BASE,
    healthpartners.API_BASE,
    medmutual.API_BASE,
    upmc.API_BASE,
    premera.API_BASE,
    network_health_wi.API_BASE,
    summacare.API_BASE,
    ucare.API_BASE,
    sentara_avmed.API_BASE,
    paramount.API_BASE,
    trillium.API_BASE,
)
FHIR_CONTINUATION_QUERY_NAMES = frozenset(
    {
        "_after",
        "_continuationtoken",
        "_cursor",
        "_getpages",
        "_getpagesid",
        "_getpagesoffset",
        "_offset",
        "_page",
        "_pageid",
        "_page_token",
        "_searchid",
        "_skip",
        "cursor",
        "cursormark",
        "ct",
        "nexttoken",
        "page",
        "pagetoken",
        "starting_after",
    }
)


class CensusRequestDeferred(Exception):
    """A queued census request must retain its shared cooldown without sending."""


async def page_entries(directory, source_record, resource_type, response_payload, page_url, persist, run_id):
    """Return one scan page's entries after any source-specific page reshaping."""
    if allcare.is_source(directory, source_record):
        return await allcare.page_entries(directory, source_record, response_payload, page_url)
    if healthpartners.is_source(directory, source_record):
        return await healthpartners.page_entries(
            directory, source_record, resource_type, response_payload, page_url, persist, run_id
        )
    return await directory.kaiser.page_entries(
        directory, source_record, resource_type, response_payload, page_url, persist, run_id
    )


def full_refresh_page_counts(directory):
    """Keep reviewed source page preferences beside source selection."""
    return {
        **dict.fromkeys(highmark.API_BASES, highmark.PAGE_SIZE),
        directory.FLORIDA_BLUE_PROVIDER_DIRECTORY_BASE: 200,
        directory.anthem.API_BASE: 1000,
        directory.CARESOURCE_PROVIDER_DIRECTORY_BASE: 1000,
        directory.HAP_PROVIDER_DIRECTORY_BASE: 1000,
        directory.kaiser.API_BASE: directory.kaiser.PAGE_COUNT,
        alliant.API_BASE: alliant.PAGE_COUNT,
        allcare.API_BASE: allcare.PAGE_COUNT,
        bcbs_idaho.API_BASE: bcbs_idaho.PAGE_COUNT,
        bcbs_la.API_BASE: bcbs_la.PAGE_COUNT,
        bcbs_ma.API_BASE: bcbs_ma.PAGE_COUNT,
        bcbs_mi.API_BASE: bcbs_mi.PAGE_COUNT,
        blue_kc.API_BASE: blue_kc.PAGE_COUNT,
        blue_shield_ca.API_BASE: blue_shield_ca.PAGE_COUNT,
        bcbs_ri.API_BASE: bcbs_ri.PAGE_COUNT,
        bcbs_ne.API_BASE: bcbs_ne.PAGE_COUNT,
        **dict.fromkeys(capital_health_plan.API_BASES, capital_health_plan.PAGE_COUNT),
        **dict.fromkeys(carefirst.API_BASES, carefirst.PAGE_COUNT),
        cascade.API_BASE: cascade.PAGE_COUNT,
        centene.API_BASE: centene.PAGE_COUNT,
        **dict.fromkeys(communitycare_ok.API_BASES, communitycare_ok.PAGE_COUNT),
        countycare.API_BASE: countycare.PAGE_COUNT,
        mclaren.API_BASE: mclaren.PAGE_COUNT,
        empower.API_BASE: empower.PAGE_COUNT,
        ESSENCE_HEALTHCARE_API_BASE: 250,
        excellus.API_BASE: excellus.PAGE_COUNT,
        FALLON_HEALTH_API_BASE: 100,
        hmsa.API_BASE: hmsa.PAGE_COUNT,
        medica.API_BASE: medica.PAGE_COUNT,
        **dict.fromkeys(mmm.API_BASES, mmm.PAGE_COUNT),
        priority_health.API_BASE: priority_health.PAGE_COUNT,
        **dict.fromkeys(subject_token_fhir.API_BASES, subject_token_fhir.PAGE_COUNT),
        univera.API_BASE: univera.PAGE_COUNT,
        THE_HEALTH_PLAN_API_BASE: 100,
        VNS_HEALTH_API_BASE: 100,
        uphp.API_BASE: uphp.PAGE_COUNT,
        nhpri.API_BASE: nhpri.PAGE_COUNT,
        american_health_advantage.API_BASE: american_health_advantage.PAGE_COUNT,
        patrius_health.API_BASE: patrius_health.PAGE_COUNT,
        providence_health_plan.API_BASE: providence_health_plan.PAGE_COUNT,
        healthpartners.API_BASE: healthpartners.PAGE_COUNT,
        medmutual.API_BASE: medmutual.PAGE_COUNT,
        upmc.API_BASE: upmc.PAGE_COUNT,
        premera.API_BASE: premera.PAGE_COUNT,
        network_health_wi.API_BASE: network_health_wi.PAGE_COUNT,
        summacare.API_BASE: summacare.PAGE_COUNT,
        ucare.API_BASE: ucare.PAGE_COUNT,
        sentara_avmed.API_BASE: sentara_avmed.PAGE_COUNT,
        paramount.API_BASE: paramount.PAGE_COUNT,
        directory.selecthealth.API_BASE: 1000,
    }


def resource_page_count_caps(directory):
    """Keep reviewed per-resource page-count caps beside source selection."""
    return {
        **{(directory.anthem.API_BASE, resource): cap for resource, cap in directory.anthem.PAGE_COUNT_CAPS.items()},
        **{
            (directory.AETNA_PROVIDER_DIRECTORY_DATA_BASE, resource_type): 30
            for resource_type in directory.AETNA_COMMERCIAL_SUPPORTED_RESOURCES
        },
        **{
            (directory.SCAN_PROVIDER_DIRECTORY_BASE, resource_type): 100
            for resource_type in directory.DEFAULT_RESOURCES
        },
        **{
            (directory.CIGNA_PROVIDER_DIRECTORY_BASE, resource): cap
            for resource, cap in directory.cigna.PAGE_COUNT_CAPS.items()
        },
        # UHC/Flex InsurancePlan accepts tiny pages but returns Azure 504s for
        # _count=10/100, so full imports must walk this resource one row at a time.
        (directory.UHC_PROVIDER_DIRECTORY_BASE, "InsurancePlan"): 1,
        **{(bcbs_idaho.API_BASE, resource): cap for resource, cap in bcbs_idaho.PAGE_COUNT_CAPS.items()},
    }


def _module_timeout_mins(*source_modules):
    """Map every scanned resource on each source module's API base or bases to that module's request timeout."""
    return {
        (api_base, resource_type): source_module.REQUEST_TIMEOUT_SECONDS
        for source_module in source_modules
        for api_base in getattr(source_module, "API_BASES", None) or (source_module.API_BASE,)
        for resource_type in source_module.RESOURCES
    }


def resource_timeout_mins(directory):
    """Keep per-source minimum request timeouts beside source selection."""
    return {
        **{(directory.anthem.API_BASE, resource_type): 180 for resource_type in directory.anthem.RESOURCES},
        **{
            (directory.pacificsource.API_BASE, resource_type): 90 for resource_type in directory.pacificsource.RESOURCES
        },
        **{
            (directory.selecthealth.API_BASE, resource_type): directory.selecthealth.REQUEST_TIMEOUT_SECONDS
            for resource_type in directory.selecthealth.RESOURCES
        },
        **_module_timeout_mins(american_health_advantage),
        **_module_timeout_mins(alliant, allcare, cascade, communitycare_ok, mclaren, empower, healthpartners),
        **_module_timeout_mins(
            summacare, sentara_avmed, paramount, blue_kc, patrius_health, bcbs_idaho, centene, providence_health_plan
        ),
        **_module_timeout_mins(
            blue_shield_ca, bcbs_ri, bcbs_ne, priority_health, nhpri, medmutual, upmc, premera, network_health_wi, ucare
        ),
        **{(bcbs_la.API_BASE, resource_type): bcbs_la.REQUEST_TIMEOUT_SECONDS for resource_type in bcbs_la.RESOURCES},
        **{(bcbs_ma.API_BASE, resource_type): bcbs_ma.REQUEST_TIMEOUT_SECONDS for resource_type in bcbs_ma.RESOURCES},
        **{(bcbs_mi.API_BASE, resource_type): bcbs_mi.REQUEST_TIMEOUT_SECONDS for resource_type in bcbs_mi.RESOURCES},
        **{
            (base, resource_type): capital_health_plan.REQUEST_TIMEOUT_SECONDS
            for base in capital_health_plan.API_BASES
            for resource_type in capital_health_plan.RESOURCES
        },
        **{
            (base, resource_type): carefirst.REQUEST_TIMEOUT_SECONDS
            for base in carefirst.API_BASES
            for resource_type in carefirst.RESOURCES
        },
        **{
            (countycare.API_BASE, resource_type): countycare.REQUEST_TIMEOUT_SECONDS
            for resource_type in countycare.RESOURCES
        },
        **{
            (excellus.API_BASE, resource_type): excellus.REQUEST_TIMEOUT_SECONDS for resource_type in excellus.RESOURCES
        },
        **{(FALLON_HEALTH_API_BASE, resource_type): 60 for resource_type in directory.DEFAULT_RESOURCES},
        **{(hmsa.API_BASE, resource_type): hmsa.REQUEST_TIMEOUT_SECONDS for resource_type in hmsa.RESOURCES},
        **{(medica.API_BASE, resource_type): medica.REQUEST_TIMEOUT_SECONDS for resource_type in medica.RESOURCES},
        **{
            (insurer.api_base, resource_type): subject_token_fhir.REQUEST_TIMEOUT_SECONDS
            for insurer in subject_token_fhir.INSURER_DIRECTORIES
            for resource_type in insurer.resources
        },
        **{(univera.API_BASE, resource_type): univera.REQUEST_TIMEOUT_SECONDS for resource_type in univera.RESOURCES},
        **dict.fromkeys(((THE_HEALTH_PLAN_API_BASE, resource_type) for resource_type in THE_HEALTH_PLAN_RESOURCES), 60),
        **{(uphp.API_BASE, resource_type): uphp.REQUEST_TIMEOUT_SECONDS for resource_type in uphp.RESOURCES},
        **{(directory.UHC_PROVIDER_DIRECTORY_BASE, resource_type): 60 for resource_type in directory.DEFAULT_RESOURCES},
        **highmark.chunked_resource_timeouts(),
        (
            directory.REVIEWED_PRACTITIONER_ROLE_TIMEOUT_BASE,
            "PractitionerRole",
        ): directory.REVIEWED_PRACTITIONER_ROLE_TIMEOUT_MIN_SECONDS,
    }


def request_interval_seconds_by_base(directory):
    """Keep per-source pacing intervals beside source selection."""
    return {
        directory.HAP_PROVIDER_DIRECTORY_BASE: 20.0,
        healthpartners.API_BASE: healthpartners.REQUEST_INTERVAL_SECONDS,
        directory.IOWA_MEDICAID_PROVIDER_DIRECTORY_BASE: 1.0,
        directory.PENNSYLVANIA_MEDICAID_PROVIDER_DIRECTORY_BASE: 1.0,
    }


def pagination_cooldown_retry_cap(directory, source_record, default_cap):
    """Return the source-specific cooldown retry cap for REST pagination."""
    return healthpartners.cooldown_retry_cap(directory, source_record, default_cap)


def pagination_cooldown_delay_seconds(directory, status_code, fhir_payload, *, max_delay_seconds, source_record):
    """Return the REST pagination cooldown delay after a terminal quick-retry failure."""
    retry_after_seconds = directory._source_retry_after_seconds(fhir_payload, max_delay_seconds=max_delay_seconds)
    if retry_after_seconds is not None:
        return retry_after_seconds
    if status_code == 429:
        fallback = directory.SOURCE_TRANSIENT_RETRY_FALLBACK_SECONDS
        return (
            healthpartners.cooldown_429_fallback_seconds(directory, source_record, fallback)
            if source_record is not None
            else fallback
        )
    return directory.REST_PAGINATION_COOLDOWN_FALLBACK_SECONDS


def linked_resource_concurrency(directory, source_record, requested_concurrency):
    """Clamp linked-resource GET concurrency to explicit source scan caps."""
    effective = max(1, int(requested_concurrency))
    configured = directory._source_metadata(source_record).get("provider_directory_resource_scan_concurrency")
    cap = (
        directory._validated_resource_scan_concurrency(configured)
        if configured is not None
        else (healthpartners.RESOURCE_SCAN_CONCURRENCY if healthpartners.is_source(directory, source_record) else None)
    )
    return min(effective, cap) if cap is not None else effective


def pagination_start_url(directory, source, url):
    """Apply position pagination only to the configured collection starts."""
    api_base = directory._canonical_base(source.get("canonical_api_base") or source.get("api_base"))
    if api_base == bcbs_minnesota.API_BASE:
        return bcbs_minnesota.start_url(directory, url)
    if api_base == blue_shield_ca.API_BASE:
        return blue_shield_ca.start_url(directory, url)
    if api_base == centene.API_BASE:
        return centene.start_url(directory, url)
    if api_base == healthpartners.API_BASE:
        return healthpartners.start_url(directory, url)
    position_pagination_bases = (
        directory.FHIR_OFFSET_PAGINATION_BASES
        | directory.FHIR_SYNTHETIC_SKIP_PAGINATION_BASES
        | directory.FHIR_SYNTHETIC_OFFSET_PAGINATION_BASES
        | directory.FHIR_SYNTHETIC_ROW_OFFSET_PAGINATION_BASES
    )
    if api_base not in position_pagination_bases:
        return url
    sorted_url = directory._url_with_replaced_query_item(
        directory.kaiser.start_url(directory, source, url), "_sort", "_id"
    )
    offset_parameter = "_skip" if api_base in directory.FHIR_SYNTHETIC_SKIP_PAGINATION_BASES else "_offset"
    return directory._url_with_replaced_query_item(sorted_url, offset_parameter, "0")


API_KEY_HEADERS = {**dict.fromkeys(highmark.API_BASES, highmark.KEY_HEADER), humana.API_BASE: humana.KEY_HEADER}


def is_credentialed_rest_source(directory, source_record):
    """Keep authenticated connection reuse limited to reviewed directories."""
    api_base = directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    return (
        api_base in API_KEY_HEADERS
        or api_base == healthpartners.API_BASE
        or bool(api_base and api_base == getattr(getattr(directory, "anthem", None), "API_BASE", None))
    )


def retry_after_limit(directory, source_record):
    """Retain full server delays for reviewed transport and explicit census contracts."""
    from process import provider_directory_network_traversal

    return (
        None
        if is_credentialed_rest_source(directory, source_record)
        or uses_census_retry_policy(directory, source_record)
        or provider_directory_network_traversal.is_source(source_record)
        else 600.0
    )


def uses_census_retry_policy(directory, source_record):
    """Identify explicit census contracts independently of legacy transport policy."""
    if directory._source_metadata(source_record).get("provider_directory_opaque_cursor_census") is True:
        return True
    return any(
        isinstance(settings_by_field, dict) and settings_by_field.get("census_mode") == directory.leaf_census.CONTRACT
        for settings_by_field in directory._last_updated_partition_resource_configs(source_record).values()
    )


def should_defer_census_retry(directory, source_record, response_by_field):
    """Let durable census callers retain server and shared cooldowns without sleeping."""
    if not uses_census_retry_policy(directory, source_record):
        return False
    return (
        directory._source_retry_after_seconds(response_by_field, max_delay_seconds=None) or 0
    ) > 0 or has_census_cooldown(directory, source_record)


def has_census_cooldown(directory, source_record):
    """Leave explicit census cooldowns to durable checkpoints, including queued sends."""
    if directory.current_version_census_contract(source_record) is not None or not uses_census_retry_policy(
        directory, source_record
    ):
        return False
    pacing_by_field = source_record.get("_provider_directory_request_pacing_state", source_record)
    return pacing_by_field.get("retry_after_monotonic", 0) > directory.time.monotonic()


def is_transient_source_fetch_failure(directory, status_code, fetch_error, *, source_record=None):
    """Classify retryable transport or HTTP status failures with source-scoped overrides."""
    if fetch_error:
        return fetch_error not in {
            directory.AETNA_RESOURCE_SEARCH_OPERATION_OUTCOME_ERROR,
            directory.RESOURCE_SEARCH_OPERATION_OUTCOME_ERROR,
            directory.CIGNA_AMBIGUOUS_EMPTY_CONTINUATION_ERROR,
            directory.SOURCE_QUOTA_EXHAUSTED_ERROR,
            "provider_directory_credentials_unavailable",
            *directory.fhir_response.OVERSIZED_RESPONSE_ERRORS,
        }
    return has_retry_after_status(directory, source_record, status_code)


def has_retry_after_status(directory, source_record, status_code):
    """Return whether status_code is retryable and eligible for Retry-After parsing."""
    return status_code in directory.SOURCE_TRANSIENT_HTTP_STATUSES or (
        source_record is not None and bcbs_ma.is_retryable_status(directory, source_record, status_code)
    )


def is_pagination_cooldown_failure(directory, status_code, fetch_error, *, source_record=None):
    """Classify cooldown failures under the reviewed source transport policy."""
    if status_code in {423, 429}:
        return True
    if (
        fetch_error is None
        and source_record is not None
        and bcbs_ma.is_retryable_status(directory, source_record, status_code)
    ):
        return True
    if (
        status_code == 500
        and fetch_error is None
        and source_record is not None
        and is_credentialed_rest_source(directory, source_record)
    ):
        return True
    if not fetch_error:
        return False
    normalized_error = fetch_error.lower()
    return "timeout" in normalized_error or "timed out" in normalized_error


def credentialed_rest_request_allowed(directory, source_record, url):
    """Reject origin, path and encoded traversal changes before resolving credentials."""
    if not is_credentialed_rest_source(directory, source_record):
        return False
    api_base = directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    if api_base == humana.API_BASE and url.partition("?")[0] not in humana.REQUEST_PATHS:
        return False
    try:
        parsed = urllib.parse.urlsplit(url)
        normalized = parsed._replace(path=posixpath.normpath(urllib.parse.unquote(parsed.path))).geturl()
        return bool(
            directory._is_url_within_api_base(normalized, api_base)
            and "%" not in parsed.path
            and not any(segment in {".", ".."} for segment in parsed.path.split("/"))
            and not parsed.fragment
            and "\\" not in url
            and not any(ord(character) < 33 for character in url)
        )
    except ValueError:
        return False


def credentialed_rest_session(directory, source_record, url):
    """Reuse a cancellable connection without enabling credentialed page prefetch."""
    session = directory._SOURCE_HTTP_SESSION.get()
    context = getattr(getattr(session, "connector", None), "_ssl", None)
    return (
        session
        if session is not None
        and not session.closed
        and isinstance(context, ssl.SSLContext)
        and context.check_hostname
        and context.verify_mode == ssl.CERT_REQUIRED
        and credentialed_rest_request_allowed(directory, source_record, url)
        and directory._credential_spec_for_source(source_record)
        else None
    )


def require_credentialed_rest_spec(directory, source_record, spec):
    """Apply the reviewed token contract before every credential lookup path."""
    if not is_credentialed_rest_source(directory, source_record):
        return
    if spec.get("query_params"):
        raise ValueError("provider_directory_credential_query_parameters_forbidden")
    oauth = directory._oauth2_spec(spec)
    api_base = directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    approved_token_url = healthpartners.TOKEN_URL if api_base == healthpartners.API_BASE else directory.anthem.TOKEN_URL
    if oauth and (
        api_base in API_KEY_HEADERS
        or directory._resolve_secret_text(oauth.get("token_url") or oauth.get("tokenUrl")) != approved_token_url
    ):
        raise ValueError("provider_directory_credential_token_url_unapproved")


def _uses_oauth_authorization(directory, spec):
    """Leave static bearer and explicit Authorization overrides on their existing path."""
    api_key_header = directory._api_key_header(spec)
    return bool(
        directory._oauth2_spec(spec)
        and not directory._resolve_secret_text(spec.get("bearer_token"))
        and not (api_key_header is not None and api_key_header[0].lower() == "authorization")
        and not any(
            str(name).lower() == "authorization" and directory._resolve_secret_text(value)
            for name, value in directory._mapping(spec.get("headers")).items()
        )
    )


async def _credentialed_oauth_token(directory, source_record, url, oauth, timeout):
    """Read a bounded cancellable token response using the existing request and cache contract."""
    request = directory._oauth2_token_request(oauth)
    if request is None:
        return None, 0
    key, now = directory._oauth2_cache_key(oauth), directory.time.time()
    cached = directory._OAUTH_TOKEN_CACHE.get(key)
    if cached and cached[1] > now:
        return cached
    session = credentialed_rest_session(directory, source_record, url)
    try:
        owner = (
            contextlib.nullcontext(session)
            if session is not None
            else directory._source_http_client_session(require_verified_tls=True)
        )
        async with owner as client:
            async with client.post(
                request.full_url,
                data=request.data,
                headers=dict(request.header_items()),
                timeout=directory.aiohttp.ClientTimeout(total=min(15, timeout)),
                allow_redirects=False,
            ) as response:
                if not 200 <= response.status < 300:
                    return None, 0
                body = await directory._read_source_http_response_body(response, timeout=timeout, max_bytes=1024 * 1024)
                payload_by_field = directory._decode_json_body(body)
    except Exception:
        return None, 0
    access_token = directory._clean_text((payload_by_field or {}).get("access_token"))
    if not access_token:
        return None, 0
    try:
        expires_in = int(payload_by_field.get("expires_in") or 3600)
    except Exception:
        expires_in = 3600
    expires_at = now + max(0, expires_in)
    if expires_at <= directory.time.time():
        return None, 0
    directory._OAUTH_TOKEN_CACHE[key] = (
        access_token,
        now + max(0, expires_in - directory.OAUTH_TOKEN_EXPIRY_SKEW_SECONDS),
    )
    return access_token, expires_at


async def credentialed_rest_options(directory, source_record, url, *, rejected_authorization=None, timeout=15):
    """Serialize token renewal and drain its cancellable HTTP cleanup under the credential lock."""
    if not credentialed_rest_request_allowed(directory, source_record, url):
        raise QualificationURLRejected("provider_directory_credential_url_outside_scope")
    require_qualification_url(directory, url)
    spec = directory._credential_spec_for_source(source_record)
    require_credentialed_rest_spec(directory, source_record, spec)
    api_base = directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    if api_base in API_KEY_HEADERS:
        header = API_KEY_HEADERS[api_base]
        api_key = directory._api_key_header(spec)
        headers_by_name = {}
        if api_key and api_key[0].lower() == header.lower():
            headers_by_name[header] = api_key[1]
            if api_base == humana.API_BASE:
                headers_by_name["Accept"] = "application/json"
        return {"headers": headers_by_name}
    oauth = directory._oauth2_spec(spec)

    async def resolve():
        """Discard only the rejected OAuth token before resolving authorized request options."""
        uses_oauth = _uses_oauth_authorization(directory, spec)
        if rejected_authorization is not None:
            if not uses_oauth:
                return None
            key = directory._oauth2_cache_key(oauth)
            cached = directory._OAUTH_TOKEN_CACHE.get(key)
            if cached is not None and rejected_authorization == f"Bearer {cached[0]}":
                directory._OAUTH_TOKEN_CACHE.pop(key)
        resolved_spec_by_field = {**spec, "oauth2": None}
        if uses_oauth:
            try:
                async with asyncio.TaskGroup() as requests:
                    token_request = requests.create_task(
                        _credentialed_oauth_token(directory, source_record, url, oauth, timeout)
                    )
            except ExceptionGroup as failure:
                raise failure.exceptions[0] from None
            token, expires_at = token_request.result()
            resolved_spec_by_field["bearer_token"] = token
        options = directory._credential_request_options_for_source(source_record, url, spec=resolved_spec_by_field)
        if uses_oauth and token:
            options["_oauth2_expiry"] = (directory._oauth2_cache_key(oauth), expires_at)
        return options

    locks = CREDENTIAL_REQUEST_LOCKS.get()
    if locks is None:
        return await resolve()
    key = directory._oauth2_cache_key(oauth)
    lock = locks.setdefault(key, asyncio.Lock())
    async with lock:
        return await resolve()


def has_current_credentialed_rest_options(directory, options):
    """Recheck token identity and expiry after pacing without token I/O under request permits."""
    expiry = options.get("_oauth2_expiry")
    if expiry is None:
        return True
    key, expires_at = expiry
    cached = directory._OAUTH_TOKEN_CACHE.get(key)
    return bool(
        cached
        and options["headers"].get("Authorization") == f"Bearer {cached[0]}"
        and expires_at > directory.time.time()
    )


def is_anonymous_source_url(url: str) -> bool:
    """Reject URL user information before selecting the anonymous HTTP session."""
    try:
        parsed_url = urllib.parse.urlsplit(url)
    except ValueError:
        return False
    return parsed_url.username is None and parsed_url.password is None


def requires_verified_session(directory, source_record):
    """Keep strict source transports independent of the ordinary TLS setting."""
    return bool(
        vsp_directory.is_source(source_record)
        or beam_directory.is_source(source_record)
        or sunlife_dental_directory.is_source(source_record)
        or united_concordia_dental_directory.is_source(source_record)
        or principal_directory.is_source(source_record)
        or careplus_dental_directory.is_source(source_record)
        or any(adapter.is_source(source_record) for adapter in CLOVER_ADAPTERS)
        or community_health_options_directory.is_source(source_record)
        or nysdoh_pnds_directory.is_source(source_record)
        or cec_vision_directory.is_source(source_record)
        or willamette_dental_directory.is_source(source_record)
        or mpcn_directory.is_source(source_record)
        or motivhealth_directory.is_source(source_record)
        or parkview_signature_care_directory.is_source(source_record)
        or prime_health_services_directory.is_source(source_record)
        or hps_directory.is_source(source_record)
        or trilogy_directory.is_source(source_record)
        or phpkc_directory.is_source(source_record)
        or apn_namci_directory.is_source(source_record)
        or zelis_directory.is_source(source_record)
        or directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
        in {
            bcbs_minnesota.API_BASE,
            directory.UHC_PROVIDER_DIRECTORY_BASE,
            medica.API_BASE,
            summacare.API_BASE,
            sentara_avmed.API_BASE,
            paramount.API_BASE,
            premera.API_BASE,
            blue_shield_ca.API_BASE,
            centene.API_BASE,
        }
        or subject_token_fhir.is_source(directory, source_record)
        or directory.current_version_census_contract(source_record) is not None
        or directory.capped_partition.enabled(directory, source_record)
        or uses_census_retry_policy(directory, source_record)
        or is_credentialed_rest_source(directory, source_record)
        or excellus.is_source(directory, source_record)
        or univera.is_source(directory, source_record)
        or directory._source_metadata(source_record).get("provider_directory_pagination_same_collection") is True
    )


_VERIFIED_SESSION_CONCURRENCY_SOURCES = (
    bcbs_mi,
    blue_shield_ca,
    centene,
    excellus,
    medica,
    univera,
    premera,
    paramount,
    subject_token_fhir,
)


@contextlib.asynccontextmanager
async def verified_session_scope(directory, source_records, *, enabled=True, request_concurrency=100):
    """Open the existing verified session only for a strict source group."""
    if not enabled or not any(requires_verified_session(directory, record) for record in source_records):
        yield
        return
    slot_map = directory.SOURCE_HTTP_REQUEST_SLOTS.get()
    session = directory._SOURCE_HTTP_SESSION.get()
    if slot_map is not None and session is not None:
        slot_map.setdefault("total", asyncio.Semaphore(max(1, session.connector.limit)))
    effective_concurrency = max(
        request_concurrency,
        directory.uhc_scan.request_concurrency(directory, source_records),
        directory.anthem.request_concurrency(directory, source_records),
        *(
            source_module.request_concurrency(directory, source_records)
            for source_module in _VERIFIED_SESSION_CONCURRENCY_SOURCES
        ),
    )
    async with directory._source_http_session_scope(
        force=True, require_verified_tls=True, request_concurrency=effective_concurrency
    ):
        token = directory.SOURCE_HTTP_REQUEST_SLOTS.set(slot_map) if slot_map is not None else None
        try:
            yield
        finally:
            if token is not None:
                directory.SOURCE_HTTP_REQUEST_SLOTS.reset(token)


async def probe_sources_with_session(directory, source_records, *, census_contract, proxy_run, **options):
    """Keep one progress batch while isolating strict source transports."""
    strict_sources = [requires_verified_session(directory, record) for record in source_records]
    is_verified = census_contract is not None or all(strict_sources)
    async with directory._source_http_session_scope(
        force=is_verified or any(strict_sources) or bool(proxy_run.bindings), require_verified_tls=is_verified
    ):
        return await directory._run_source_probe_batch(source_records, **options)


async def probe_source(directory, source_record, *, timeout, run_id):
    """Qualify the selected source over its declared transport."""
    if vsp_directory.is_source(source_record):
        return await vsp_directory.probe(directory, source_record, timeout=timeout, run_id=run_id)
    if upmc.is_source(directory, source_record):
        return await upmc.probe(directory, source_record, timeout=timeout, run_id=run_id)
    if directory._uses_uhc_official_file_connector(source_record):
        return await directory._probe_uhc_official_file_connector(
            source_record,
            timeout=timeout,
            run_id=run_id,
        )
    if directory._uses_alohr_graphql_connector(source_record):
        return await directory._probe_alohr_graphql_connector(source_record, timeout=timeout, run_id=run_id)
    metadata_urls = directory._candidate_metadata_urls(source_record)
    if not metadata_urls:
        source_probe_map = {
            "status": "no_api",
            "http_status": None,
            "response_time_ms": 0,
            "url": None,
            "error": "missing api_base",
            "run_id": run_id,
        }
        return source_probe_map, None
    missing_credential_result = await resolve_probe_credentials(
        directory._credential_probe_short_circuit,
        source_record,
        metadata_urls,
        run_id=run_id,
        run_in_thread=is_credentialed_rest_source(directory, source_record),
    )
    if missing_credential_result:
        return missing_credential_result
    collection_probe = await probe_declared_collection(directory, source_record, timeout=timeout, run_id=run_id)
    if collection_probe is not None:
        return collection_probe
    best_probe: dict[str, Any] | None = None
    best_payload: dict[str, Any] | None = None
    for candidate_base, metadata_url in metadata_urls:
        candidate_probe_map, capability_payload = await directory._probe_metadata_candidate(
            source_record,
            candidate_base,
            metadata_url,
            timeout=timeout,
            run_id=run_id,
        )
        if candidate_probe_map["status"] == "valid":
            return candidate_probe_map, capability_payload
        if best_probe is None or candidate_probe_map.get("http_status") == 200:
            best_probe = candidate_probe_map
            best_payload = capability_payload
    assert best_probe is not None
    return best_probe, best_payload


async def probe_with_deadline(directory, source_record, *, isolate_tls, timeout, run_id, hard_timeout):
    """Keep the existing probe timeout inside its source's transport scope."""
    async with verified_session_scope(directory, [source_record], enabled=isolate_tls):
        return await asyncio.wait_for(
            directory._probe_source(source_record, timeout=timeout, run_id=run_id), timeout=hard_timeout
        )


DEFAULT_PROBE_FLUSH_EVERY = 50
SOURCE_PROBE_HARD_TIMEOUT_OVERRIDE: int | None = None


def probe_flush_every() -> int:
    """Retain bounded capability and source update batches."""
    return max(1, int(DEFAULT_PROBE_FLUSH_EVERY))


LOCATOR_ADAPTERS = (
    nomi_directory,
    eyemed_directory,
    guardian_directory,
    beam_directory,
    ameritas_directory,
    careplus_dental_directory,
    *CLOVER_ADAPTERS,
    community_health_options_directory,
    davis_vision_directory,
    sunlife_dental_directory,
    superior_vision_directory,
    united_concordia_dental_directory,
    unum_vision_directory,
    truassure_dental_directory,
    canopy_dental_directory,
    cofinity_directory,
    first_health_directory,
    principal_directory,
    nysdoh_pnds_directory,
    cec_vision_directory,
    willamette_dental_directory,
    vba_vision_directory,
    vision_care_direct_directory,
    mpcn_directory,
    motivhealth_directory,
    parkview_signature_care_directory,
    prime_health_services_directory,
    hps_directory,
    three_rivers_preferred_directory,
    trilogy_directory,
    phpkc_directory,
    uha_directory,
    apn_namci_directory,
    zelis_directory,
    ohio_health_choice_directory,
    ohio_ppo_connect_directory,
    trinity_health_michigan_directory,
    henry_ford_directory,
    valenz_health_directory,
    *ROSTER_ADAPTERS,
)
DIRECTORY_SOURCE_IDS = frozenset(a.SOURCE_ID for a in (vsp_directory, *LOCATOR_ADAPTERS))
DIRECTORY_FETCH_MODES = frozenset(a.TRANSPORT for a in (vsp_directory, *LOCATOR_ADAPTERS))
# Explicit-only feeds outside the acquisition manifest are absent from general refreshes.
RETAINED_SOURCE_IDS = frozenset(adapter.SOURCE_ID for adapter in (*ROSTER_ADAPTERS, *CLOVER_ADAPTERS))


def search_directory_adapter(source_record):
    """Match one supported publisher JSON adapter by its registered identity."""
    if vsp_directory.is_source(source_record):
        return vsp_directory
    return next((adapter for adapter in LOCATOR_ADAPTERS if adapter.is_source(source_record)), None)


def requested_directory_adapter(source_ids, source_query, census_request):
    """Resolve explicit selectors outside the FHIR census path."""
    if census_request is not None:
        return None
    if vsp_directory.explicit_selection(source_ids, source_query):
        return vsp_directory
    return next((adapter for adapter in LOCATOR_ADAPTERS if adapter.is_explicit_selection(source_ids)), None)


def require_directory_task(adapter, task, *, test_mode):
    """Enforce source-specific restrictions before acquisition."""
    if adapter is vsp_directory:
        vsp_directory.require(not test_mode, "vsp_test_capture_forbidden")
    else:
        adapter.require_task(task, test_mode=test_mode)


def is_anonymous_directory_source(directory, source_record):
    """Keep browser-backed sources independent of origin credentials."""
    adapter = search_directory_adapter(source_record)
    if adapter is None:
        return False
    if directory._credential_spec_for_source(source_record):
        if adapter is vsp_directory:
            vsp_directory.require(False, "vsp_source_credentials_forbidden")
        raise ValueError(f"{adapter.capture.PREFIX}_origin_credentials_forbidden")
    return True


def require_directory_acquisition(source_record, source_ids, resources, is_unbounded_deferred):
    """Require the full normalized resource profile and existing candidate writer."""
    adapter = search_directory_adapter(source_record)
    if source_ids != [adapter.SOURCE_ID] or set(resources) != set(adapter.RESOURCE_TYPES) or not is_unbounded_deferred:
        if adapter is vsp_directory:
            vsp_directory.require(False, "vsp_full_deferred_acquisition_required")
        raise ValueError(f"{adapter.capture.PREFIX}_full_deferred_acquisition_required")


def resource_endpoint_signature(directory, source_record):
    """Keep ordinary endpoint identities stable and strict aliases in separate scans."""
    signature_items = tuple(
        (field, directory._clean_text(source_record.get(field)) or "")
        for field in sorted(directory.RESOURCE_ENDPOINT_FIELDS.values())
    )
    adapter = search_directory_adapter(source_record)
    connector_contract = (
        adapter.endpoint_contract() if adapter else directory._alohr_graphql_acquisition_contract(source_record)
    )
    if connector_contract is not None:
        signature_items += (
            (
                "connector_acquisition_contract",
                directory._stable_identity_json(connector_contract),
            ),
        )
    census_contract = directory.current_version_census_contract(source_record)
    if census_contract is not None:
        signature_items += (
            (
                "current_version_census_identity",
                directory._stable_identity_json(census_contract.identity()),
            ),
        )
    network_snapshot = directory._source_metadata(source_record).get("provider_directory_network_snapshot")
    if network_snapshot is not None:
        signature_items += (("provider_directory_network_snapshot", directory._stable_identity_json(network_snapshot)),)
    if directory._source_metadata(source_record).get("provider_directory_pagination_same_collection") is True:
        signature_items += (("provider_directory_pagination_same_collection", "true"),)
    return signature_items


def capital_blue_cross_product_seed_rows(directory):
    """Keep the official public product contracts separate from the legacy candidate."""
    seed_rows = []
    for product, path in (("Medicare", "public-ma"), ("CHIP", "public-chip")):
        base = f"https://api.capitalbluecrossfhir.com/r4/{path}"
        priority_resources = ["Location", "HealthcareService", "PractitionerRole", "OrganizationAffiliation"]
        if product == "CHIP":
            priority_resources = ["HealthcareService", "Location", "OrganizationAffiliation", "PractitionerRole"]
        priority_resources += ["Practitioner", "Organization", "InsurancePlan", "Endpoint"]
        seed_rows.append(
            {
                "id": f"capital-blue-cross-{product.lower()}-provider-directory",
                "org_name": "Capital Blue Cross",
                "plan_name": f"Capital Blue Cross {product} Provider Directory",
                "api_base": base,
                "auth_type": "none",
                "requires_registration": False,
                "fhir_version": "4.0.1",
                "source": "capital-blue-cross-public-directory",
                "source_detail": "official public product-specific Provider Directory FHIR API",
                "source_url": "https://www.capbluecross.com/wps/portal/cap/about/developer",
                "metadata_json": {
                    "provider_directory_confirmed_base": base,
                    "provider_directory_confirmed_metadata_url": f"{base}/metadata",
                    "provider_directory_confirmed_catalog_url": (
                        "https://www.capbluecross.com/wps/portal/cap/about/developer"
                    ),
                    "provider_directory_supported_resources": list(directory.DEFAULT_RESOURCES),
                    "provider_directory_fully_enumerable_resources": list(directory.DEFAULT_RESOURCES),
                    "provider_directory_expected_nonempty_resources": list(directory.PUBLIC_DIRECTORY_SEVEN_RESOURCES),
                    "provider_directory_resource_page_count_caps": {
                        resource: 100 for resource in directory.DEFAULT_RESOURCES
                    },
                    "provider_directory_coverage_mode": "full",
                    "provider_directory_acquisition_enabled": True,
                    "provider_directory_pagination_same_collection": True,
                    "provider_directory_resource_fetch_order": priority_resources,
                    "provider_directory_bulk_export_auto_enabled": False,
                    "provider_directory_bulk_export_eligible": False,
                },
            }
        )
    return seed_rows


async def fetch_same_collection(directory, source_record, url, *, timeout):
    """Keep opted-in anonymous requests byte-exact in an existing verified session."""
    session = directory._SOURCE_HTTP_PINNED_ANONYMOUS_SESSION.get()
    if session is None:
        session = directory._rest_page_prefetch_session(source_record, url)
    if session is None:
        raise RuntimeError("provider_directory_pagination_anonymous_session_required")
    observation = source_record.get("_http_concurrency_observation")
    if observation is not None:
        observation["active"] += 1
        observation["peak"] = max(observation["peak"], observation["active"])
    try:
        # Opt-in only, so sources without the metadata key keep their existing request options.
        gzip_options = (
            {"allow_gzip": True}
            if directory._source_metadata(source_record).get("provider_directory_pagination_gzip") is True
            else {}
        )
        return await directory._fetch_json_with_source_session(
            session, url, timeout=timeout, allow_redirects=False, preserve_url_bytes=True, **gzip_options
        )
    finally:
        if observation is not None:
            observation["active"] -= 1


def pagination_host_key(directory, url_or_host: str | None) -> str | None:
    """Normalize only verified HTTPS origins for source continuation policy."""
    text = directory._clean_text(url_or_host)
    if not text:
        return None
    parsed = urllib.parse.urlsplit(text if "://" in text else f"https://{text}")
    if parsed.scheme.lower() != "https" or not parsed.hostname:
        return None
    try:
        port = parsed.port or 443
    except ValueError:
        return None
    return f"{parsed.hostname.lower()}:{port}"


def pagination_allowed_hosts(
    directory,
    source_record: dict,
    current_url: str,
) -> set[str]:
    """Keep configured host allowances within verified HTTPS origins."""
    api_base = directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    allowed_hosts = {
        host_key
        for candidate_url in (api_base, current_url)
        if (host_key := directory._pagination_host_key(candidate_url))
    }
    configured_hosts = directory._string_list(
        directory._source_metadata(source_record).get("provider_directory_pagination_allowed_hosts")
    )
    for configured_host in configured_hosts:
        if host_key := directory._pagination_host_key(configured_host):
            allowed_hosts.add(host_key)
    return allowed_hosts


def is_trusted_fhir_pagination_url(
    directory,
    source_record: dict,
    current_url: str,
    next_url: str,
) -> bool:
    """Retain the existing host policy and optional exact collection boundary."""
    api_base = directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    if api_base in highmark.API_BASES:
        # HAPI returns search handles on the tenant root instead of the collection.
        try:
            parsed_next = urllib.parse.urlsplit(next_url)
        except ValueError:
            return False
        base_path = urllib.parse.urlsplit(api_base).path
        if parsed_next.path.rstrip("/") == base_path:
            handles = urllib.parse.parse_qs(parsed_next.query, keep_blank_values=True).get("_getpages", [])
            if len(handles) != 1 or not handles[0]:
                return False
        current_path = urllib.parse.urlsplit(current_url).path
        current_resource = current_path.rsplit("/", 1)[-1]
        return fhir_census_pagination_url_allowed(
            api_base=api_base,
            resource_types=(current_resource,) if current_resource in directory.DEFAULT_RESOURCES else (),
            next_url=next_url,
        )
    parsed_next = urllib.parse.urlsplit(next_url)
    next_host_key = directory._pagination_host_key(next_url)
    return bool(
        next_host_key
        and next_host_key in directory._pagination_allowed_hosts(source_record, current_url)
        and parsed_next.username is None
        and parsed_next.password is None
        and not parsed_next.fragment
        and (
            not uses_census_retry_policy(directory, source_record)
            or census_pagination_url_allowed(directory, source_record, next_url)
        )
        and (
            directory._source_metadata(source_record).get("provider_directory_pagination_same_collection") is not True
            or parsed_next.path == urllib.parse.urlsplit(current_url).path
        )
    )


def census_pagination_url_allowed(directory, source_record, next_url):
    """Limit explicit directory census cursors to their exact public API and resource paths."""
    api_base = directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    if not api_base:
        return False
    resources = directory._source_supported_resource_types(source_record)
    return fhir_census_pagination_url_allowed(
        api_base=api_base,
        resource_types=directory.DEFAULT_RESOURCES if resources is None else resources,
        next_url=next_url,
    )


def has_fhir_continuation_query(url: str) -> bool:
    """Recognize existing FHIR cursor names without rewriting opaque query values."""
    query_names = {
        name.lower()
        for name, _value in urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query, keep_blank_values=True)
    }
    return bool(FHIR_CONTINUATION_QUERY_NAMES.intersection(query_names))


def fhir_census_pagination_url_allowed(*, api_base, resource_types, next_url):
    """Admit exact resource paths or a source-issued cursor at the API base."""
    try:
        parsed_next = urllib.parse.urlsplit(next_url)
        parsed_base = urllib.parse.urlsplit(api_base)
        base_path = parsed_base.path.rstrip("/")
        allowed_paths = {base_path, base_path + "/", *(f"{base_path}/{resource}" for resource in resource_types)}
        return bool(
            parsed_base.scheme == "https"
            and parsed_base.hostname
            and parsed_next.scheme == "https"
            and parsed_next.hostname == parsed_base.hostname
            and (parsed_next.port if parsed_next.port is not None else 443)
            == (parsed_base.port if parsed_base.port is not None else 443)
            and parsed_next.username is None
            and parsed_next.password is None
            and not parsed_next.fragment
            and parsed_next.path in allowed_paths
            and (parsed_next.path not in {base_path, base_path + "/"} or has_fhir_continuation_query(next_url))
            and "%" not in parsed_next.path
            and "\\" not in next_url
            and not any(ord(character) < 33 for character in next_url)
        )
    except ValueError:
        return False


class QualificationURLRejected(ValueError):
    """A qualification request would leave the selected endpoint scope."""


class _NoQualificationRedirects(urllib.request.HTTPRedirectHandler):
    """Keep qualification evidence and credentials at the admitted destination."""

    def redirect_request(self, *_args, **_kwargs):
        """Return the redirect response without contacting its destination."""
        return None


def require_qualification_url(directory, url):
    """Admit the effective path before resolving credentials or contacting a source."""
    api_base = QUALIFICATION_API_BASE.get()
    if api_base is None:
        return
    try:
        parsed = urllib.parse.urlsplit(url)
        normalized = parsed._replace(path=posixpath.normpath(urllib.parse.unquote(parsed.path))).geturl()
        is_scoped = directory._is_url_within_api_base(normalized, api_base)
    except ValueError:
        is_scoped = False
    if (
        not is_scoped
        or parsed.scheme not in {"http", "https"}
        or parsed.fragment
        or "\\" in url
        or any(ord(character) < 33 for character in url)
    ):
        raise QualificationURLRejected("provider_directory_qualification_url_outside_scope")


def open_source_request(directory, request, *, timeout):
    """Refuse qualification and continuation redirects before contacting another destination."""
    reviewed_base = getattr(getattr(directory, "anthem", None), "API_BASE", None)
    is_credentialed = bool(
        reviewed_base and credentialed_rest_request_allowed(directory, {"api_base": reviewed_base}, request.full_url)
    )
    is_subject_token = subject_token_fhir.is_request_url(directory, request.full_url)
    is_verified = is_credentialed or is_subject_token  # a Subject-Token header never travels over unverified TLS
    context = directory._ssl_context(require_verified=True) if is_verified else directory._ssl_context()
    if (
        QUALIFICATION_API_BASE.get() is None
        and not directory._has_fhir_continuation_query(request.full_url)
        and not is_verified
        and not carefirst.is_request_url(request.full_url)
        and not sentara_avmed.is_request_url(request.full_url)
    ):
        return directory.christus.open_source_request(request, timeout=timeout, context=context)
    opener = urllib.request.build_opener(urllib.request.HTTPSHandler(context=context), _NoQualificationRedirects())
    return opener.open(request, timeout=timeout)


async def resolve_probe_credentials(credential_lookup, *args, run_in_thread=False, **kwargs):
    """Keep qualification credential I/O off-loop and ordinary probes unchanged."""
    if QUALIFICATION_API_BASE.get() is None and not run_in_thread:
        return credential_lookup(*args, **kwargs)
    return await asyncio.to_thread(credential_lookup, *args, **kwargs)


def declared_probe_target(directory, source_record):
    """Share the fetchable collection and resolved base across request and deadline budgets."""
    resource_type = directory._source_metadata(source_record).get("provider_directory_probe_resource")
    if (
        not isinstance(resource_type, str)
        or resource_type not in directory.RESOURCE_ENDPOINT_FIELDS
        or directory.current_version_census_contract(source_record) is not None
    ):
        return None
    resource_url = directory._resource_start_url(source_record, resource_type, page_count=1)
    if resource_url is None:
        return None
    api_base = directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    api_base = api_base or directory._resource_or_metadata_parent_base(resource_url)
    return (resource_type, api_base) if api_base is not None else None


async def probe_declared_collection(directory, source_record, *, timeout, run_id):
    """Probe an explicitly configured collection when metadata is unavailable."""
    probe_target = declared_probe_target(directory, source_record)
    if probe_target is None:
        return None
    resource_type, api_base = probe_target
    timeout = directory._source_resource_timeout(
        {**source_record, "canonical_api_base": api_base}, resource_type, timeout
    )
    resource_probe = await directory._probe_resource_access(
        source_record, api_base, {}, timeout=timeout, resource_type=resource_type
    )
    if resource_probe is None:
        return None
    status = resource_probe["status"]
    error = resource_probe.get("error")
    if status == "reachable":
        status = "valid" if resource_probe.get("search_bundle_valid") is True else "resource_error"
        if status != "valid":
            error = "resource search did not return a valid search Bundle"
    credential = await resolve_probe_credentials(
        directory._credential_request_options_for_source,
        source_record,
        resource_probe["url"],
        run_in_thread=is_credentialed_rest_source(directory, source_record),
    )
    return {
        **resource_probe,
        "status": status,
        "error": error,
        "api_base": api_base,
        "run_id": run_id,
        "credential": credential["descriptor"],
        "resource_probe": resource_probe,
    }, None


def open_token_request(directory, request, *, timeout):
    """Allow the configured token origin while refusing qualification redirects."""
    if request.full_url == getattr(getattr(directory, "anthem", None), "TOKEN_URL", None):
        opener = urllib.request.build_opener(
            urllib.request.HTTPSHandler(context=directory._ssl_context(require_verified=True)),
            _NoQualificationRedirects(),
        )
        return opener.open(request, timeout=timeout)
    if QUALIFICATION_API_BASE.get() is None:
        return urllib.request.urlopen(request, timeout=timeout, context=directory._ssl_context())
    return open_source_request(directory, request, timeout=timeout)


def is_search_bundle_valid(directory, payload, resource_type):
    """Apply strict search validation while admitting informational search outcomes."""
    if not isinstance(payload, dict) or not isinstance(payload.get("entry", []), list):
        return False
    resource_entries = []
    for entry in payload.get("entry", []):
        resource = entry.get("resource") if isinstance(entry, dict) else None
        search = entry.get("search") if isinstance(entry, dict) else None
        if isinstance(resource, dict) and resource.get("resourceType") == "OperationOutcome":
            issues = resource.get("issue")
            if (
                isinstance(search, dict)
                and search.get("mode") == "outcome"
                and isinstance(issues, list)
                and issues
                and all(
                    isinstance(issue, dict) and isinstance(issue.get("code"), str) and issue["code"] for issue in issues
                )
                and not directory._has_operation_outcome_error(resource)
            ):
                continue
        resource_entries.append(entry)
    if payload.get("entry") and not resource_entries:
        return False
    return directory._current_version_census_bundle_error({**payload, "entry": resource_entries}, resource_type) is None


_ISOLATED_ACQUISITION_FLAGS = {
    "import_resources": True,
    "defer_typed_materialization": True,
    "full_refresh": True,
    "probe": False,
    "bulk_export": False,
    "stale_cleanup": False,
    "publish_artifacts": False,
    "publish_after_acquisition": False,
    "publish_corroboration": False,
}


def resource_import_selection_metrics(source_count: int) -> dict[str, int]:
    """Keep the existing selection counters stable for every acquisition path."""
    return {
        "source_import_sources_considered": source_count,
        "source_import_sources_selected": 0,
        "source_import_skipped_blocked_source": 0,
        "source_import_skipped_blocked_source_shared_backend_unverified": 0,
        "source_import_skipped_blocked_source_coverage_mode_probe_only": 0,
        "source_import_skipped_blocked_source_network_snapshot_named_source_required": 0,
        "source_import_skipped_blocked_source_network_snapshot_exact_resources_required": 0,
        "source_import_skipped_blocked_source_network_snapshot_source_mismatch": 0,
        "source_import_skipped_blocked_source_fully_enumerable_resources_empty": 0,
        "source_import_skipped_blocked_source_upstream_search_window_incomplete": 0,
        "source_import_skipped_missing_api_base": 0,
        "source_import_skipped_probe_not_valid": 0,
        "source_import_skipped_open_only": 0,
        "source_import_skipped_validation_status": 0,
        "source_import_skipped_auth_required_policy": 0,
        "source_import_skipped_manual_only": 0,
        "source_import_sources_selected_live_probe_valid": 0,
        "source_import_sources_selected_checkpoint_retry": 0,
        "source_import_sources_selected_declared_credentialed": 0,
        "source_import_sources_selected_auth_required_seed": 0,
    }


def source_probe_hard_timeout_seconds(directory, source_record, *, timeout):
    """Bound the shared probe above its request budget unless explicitly overridden."""
    if directory._uses_uhc_official_file_connector(source_record):
        return max(timeout + 1, 35)
    request_count = max(1, len(directory._candidate_metadata_urls(source_record))) * 2
    probe_target = declared_probe_target(directory, source_record)
    if probe_target is not None:
        resource_type, api_base = probe_target
        timeout = directory._source_resource_timeout(
            {**source_record, "canonical_api_base": api_base}, resource_type, timeout
        )
        request_count = 1
    if SOURCE_PROBE_HARD_TIMEOUT_OVERRIDE is not None:
        return max(1, int(SOURCE_PROBE_HARD_TIMEOUT_OVERRIDE))
    return max(timeout + 1, (timeout * request_count) + 2)


def _qualification_probe_timeout_seconds(directory, source_record, *, timeout):
    """Keep the qualification deadline above its synchronous request budget."""
    target = declared_probe_target(directory, source_record)
    request_count = max(1, len(directory._candidate_metadata_urls(source_record))) * 2
    if target is not None:
        resource_type, api_base = target
        timeout = directory._source_resource_timeout(
            {**source_record, "canonical_api_base": api_base}, resource_type, timeout
        )
        request_count = 1
    return max(
        directory._source_probe_hard_timeout_seconds(source_record, timeout=timeout),
        timeout * request_count + 2,
    )


async def _scoped_qualification_probe(directory, source_record, *, timeout, run_id):
    api_base = directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    if not api_base:
        raise QualificationURLRejected("provider_directory_qualification_url_outside_scope")
    token = QUALIFICATION_API_BASE.set(api_base)
    try:
        for resource_type in directory.RESOURCE_ENDPOINT_FIELDS:
            resource_url = directory._resource_start_url(source_record, resource_type, page_count=1)
            if resource_url is not None:
                require_qualification_url(directory, resource_url)
        async with verified_session_scope(directory, [source_record]):
            return await asyncio.wait_for(
                directory._probe_source(source_record, timeout=timeout, run_id=run_id),
                timeout=_qualification_probe_timeout_seconds(directory, source_record, timeout=timeout),
            )
    finally:
        QUALIFICATION_API_BASE.reset(token)


def validate_endpoint_scope(
    directory,
    source_records: list[dict[str, Any]],
    requested_scope: str | None,
) -> str | None:
    """Require selected source bases to match the requested endpoint scope."""
    if not requested_scope:
        return None
    canonical_scope = directory._canonical_base(requested_scope)
    if not canonical_scope:
        raise RuntimeError("provider_directory_endpoint_scope_invalid")
    resolved_base_values = [
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
        for source_record in source_records
    ]
    if not resolved_base_values or any(not value for value in resolved_base_values):
        raise RuntimeError("provider_directory_endpoint_scope_unresolved_base")
    resolved_bases = set(resolved_base_values)
    if len(resolved_bases) != 1:
        raise RuntimeError("provider_directory_endpoint_scope_multiple_bases")
    if canonical_scope not in resolved_bases:
        raise RuntimeError("provider_directory_endpoint_scope_mismatch")
    return canonical_scope


async def qualify_stale_isolated_source(directory, source_rows, task, *, timeout, run_id):
    """Refresh one stale seed verdict with transport reads, without catalog probe writes."""
    if (
        not directory.is_source_storage_required()
        or getattr(source_policy._FACTORY.get(), "storage_binding", None) is None
        or any(task.get(name) is not required_value for name, required_value in _ISOLATED_ACQUISITION_FLAGS.items())
        or task.get("publish_source_dataset_only", False) is not False
        or task.get("seed_only")
        or task.get("test")
        or task.get("test_mode")
        or task.get("retry_of_run_id")
        or task.get("provider_directory_pagination_root_run_id")
        or len(source_rows) != 1
    ):
        return source_rows
    source_record = source_rows[0]
    if (
        task.get("source_ids") != [source_record["source_id"]]
        or directory._clean_text(source_record.get("last_validated_status")) != "valid_non_fhir"
        or directory.current_version_census_contract(source_record) is not None
        or directory._uses_alohr_graphql_connector(source_record)
        or directory._uses_uhc_official_file_connector(source_record)
        or search_directory_adapter(source_record)
    ):
        return source_rows
    decision = directory._resource_import_source_decision(
        source_record,
        valid_source_ids=None,
        open_only=bool(task.get("open_only", True)),
        include_auth_required=bool(task.get("include_auth_required", False)),
        checkpoint_retry_ids=set(),
        requested_resource_types=directory._selected_resources(task.get("resources")),
    )
    if decision.skip_metric != "source_import_skipped_validation_status":
        return source_rows
    directory._validate_provider_directory_endpoint_scope(source_rows, task.get("provider_directory_endpoint_scope"))
    try:
        probe, _capability = await _scoped_qualification_probe(directory, source_record, timeout=timeout, run_id=run_id)
    except TimeoutError, QualificationURLRejected:
        return source_rows
    resource_probe = probe.get("resource_probe") or {}
    expected_base = directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    if (
        probe.get("status") == "valid"
        and probe.get("http_status") == 200
        and probe.get("error") is None
        and directory._canonical_base(probe.get("api_base")) == expected_base
        and expected_base
        and directory._is_url_within_api_base(resource_probe.get("url") or "", expected_base)
        and resource_probe.get("status") == "reachable"
        and resource_probe.get("http_status") == 200
        and resource_probe.get("error") is None
        and resource_probe.get("search_bundle_valid") is True
    ):
        return [{**source_record, "last_validated_status": "valid"}]
    return source_rows


async def fetch_unpaced_source_json(directory, source_record, url, *, timeout):
    """Fetch through the admitted source transport without anonymous downgrade."""
    directory.source_selection.require_qualification_url(directory, url)
    proxy_run = directory.source_proxy.selected_run(directory, source_record)
    if proxy_run is not None:
        return await proxy_run.fetch(source_record, url, timeout=timeout)
    census_contract = directory.current_version_census_contract(source_record)
    if census_contract is not None:
        if directory._has_source_declared_credentialed_access(source_record) or directory._credential_spec_for_source(
            source_record
        ):
            raise RuntimeError("provider_directory_current_version_census_credentials_forbidden")
        census_session = directory._SOURCE_HTTP_SESSION.get()
        if census_session is None or census_session.closed:
            raise RuntimeError("provider_directory_current_version_census_session_required")
        return await directory._fetch_json_with_source_session(
            census_session,
            url,
            timeout=timeout,
            allow_redirects=False,
            preserve_url_bytes=True,
        )
    if directory.capped_partition.enabled(directory, source_record):
        capped_session = directory._SOURCE_HTTP_SESSION.get()
        if capped_session is None or capped_session.closed:
            raise RuntimeError("provider_directory_capped_search_session_required")
        if directory._has_source_declared_credentialed_access(source_record) or directory._credential_spec_for_source(
            source_record
        ):
            raise RuntimeError("provider_directory_capped_search_anonymous_required")
        return await directory._fetch_json_with_source_session(
            capped_session,
            url,
            timeout=timeout,
            allow_redirects=False,
            preserve_url_bytes=True,
        )
    if directory._source_metadata(source_record).get("provider_directory_pagination_same_collection") is True:
        return await fetch_same_collection(directory, source_record, url, timeout=timeout)
    if directory.source_selection.is_credentialed_rest_source(directory, source_record):
        return await fetch_credentialed_rest_json(directory, source_record, url, timeout=timeout)
    if _uses_gzip_source_transport(directory, source_record):
        return await fetch_gzip_source_json(directory, source_record, url, timeout=timeout)
    pinned_session = directory._SOURCE_HTTP_PINNED_ANONYMOUS_SESSION.get()
    if pinned_session is not None:
        return await directory._fetch_json_with_source_session(
            pinned_session, url, timeout=timeout, allow_redirects=True
        )
    options = await directory.source_selection.resolve_probe_credentials(
        directory._credential_request_options_for_source, source_record, url
    )
    if not options["headers"] and not options["query_params"]:
        return await directory._fetch_json(url, timeout=timeout)
    return await directory._fetch_json_with_options(
        url, timeout=timeout, extra_headers=options["headers"], query_params_by_name=options["query_params"]
    )


def _uses_gzip_source_transport(directory, source_record) -> bool:
    """Match reviewed anonymous sources that route through the gzip transport helper."""
    return bool(
        directory.uhc_scan.is_source(directory, source_record)
        or bcbs_la.is_source(directory, source_record)
        or bcbs_ma.is_source(directory, source_record)
        or blue_kc.is_source(directory, source_record)
        or bcbs_nc.is_source(directory, source_record)
        or bcbs_mi.is_source(directory, source_record)
        or blue_shield_ca.is_source(directory, source_record)
        or centene.is_source(directory, source_record)
        or carefirst.is_source(directory, source_record)
        or excellus.is_source(directory, source_record)
        or medica.is_source(directory, source_record)
        or subject_token_fhir.is_source(directory, source_record)
        or univera.is_source(directory, source_record)
        or premera.is_source(directory, source_record)
        or summacare.is_source(directory, source_record)
        or sentara_avmed.is_source(directory, source_record)
    )


async def fetch_gzip_source_json(directory, source_record, url, *, timeout):
    """Ask for gzip, keeping configured credentials; the decoder keeps the existing size limits."""
    if bcbs_la.is_source(directory, source_record):
        return await bcbs_la.fetch_json(directory, source_record, url, timeout=timeout)
    if bcbs_ma.is_source(directory, source_record):
        return await bcbs_ma.fetch_json(directory, source_record, url, timeout=timeout)
    if blue_kc.is_source(directory, source_record):
        return await blue_kc.fetch_json(directory, source_record, url, timeout=timeout)
    if bcbs_nc.is_source(directory, source_record):
        return await bcbs_nc.fetch_json(directory, source_record, url, timeout=timeout)
    if bcbs_mi.is_source(directory, source_record):
        return await bcbs_mi.fetch_gzip_json(directory, source_record, url, timeout=timeout)
    if blue_shield_ca.is_source(directory, source_record):
        return await blue_shield_ca.fetch_json(directory, source_record, url, timeout=timeout)
    if centene.is_source(directory, source_record):
        return await centene.fetch_json(directory, source_record, url, timeout=timeout)
    if carefirst.is_source(directory, source_record):
        return await carefirst.fetch_json(directory, source_record, url, timeout=timeout)
    if excellus.is_source(directory, source_record):
        return await excellus.fetch_gzip_json(directory, source_record, url, timeout=timeout)
    if univera.is_source(directory, source_record):
        return await univera.fetch_gzip_json(directory, source_record, url, timeout=timeout)
    if medica.is_source(directory, source_record):
        return await medica.fetch_json(directory, source_record, url, timeout=timeout)
    if premera.is_source(directory, source_record):
        return await premera.fetch_json(directory, source_record, url, timeout=timeout)
    if summacare.is_source(directory, source_record):
        return await summacare.fetch_json(directory, source_record, url, timeout=timeout)
    if sentara_avmed.is_source(directory, source_record):
        return await sentara_avmed.fetch_json(directory, source_record, url, timeout=timeout)
    if subject_token_fhir.is_source(directory, source_record):
        return await subject_token_fhir.fetch_json(directory, source_record, url, timeout=timeout)
    options = await directory.source_selection.resolve_probe_credentials(
        directory._credential_request_options_for_source, source_record, url
    )
    if options["headers"] or options["query_params"]:
        return await directory._fetch_json_with_options(
            url,
            timeout=timeout,
            extra_headers=options["headers"],
            query_params_by_name=options["query_params"],
            allow_gzip=True,
        )
    session = directory._SOURCE_HTTP_SESSION.get()
    if session is None or session.closed:
        return await directory._fetch_json(url, timeout=timeout)
    return await directory._fetch_json_with_source_session(session, url, timeout=timeout, allow_gzip=True)


def uses_credentialed_rest_transport(directory, source_record):
    """Keep credentialed admission behind existing proxy and anonymous transport contracts."""
    return bool(
        is_credentialed_rest_source(directory, source_record)
        and directory.source_proxy.selected_run(directory, source_record) is None
        and directory.current_version_census_contract(source_record) is None
        and not directory.capped_partition.enabled(directory, source_record)
        and directory._source_metadata(source_record).get("provider_directory_pagination_same_collection") is not True
    )


async def send_authenticated_page(directory, source_record, url, *, timeout, headers_by_name):
    """Send one authorized page with the existing verified transport and exact URL bytes."""
    session = directory.source_selection.credentialed_rest_session(directory, source_record, url)
    api_base = directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    if session is not None or api_base in API_KEY_HEADERS:
        owner = (
            contextlib.nullcontext(session)
            if session is not None
            else directory._source_http_client_session(require_verified_tls=True)
        )
        async with owner as client:
            return await directory._fetch_json_with_source_session(
                client,
                url,
                timeout=timeout,
                allow_redirects=False,
                preserve_url_bytes=True,
                extra_headers=headers_by_name,
                allow_gzip=True,
            )
    return await directory._fetch_json_with_options(
        url, timeout=timeout, extra_headers=headers_by_name, allow_gzip=True
    )


async def fetch_credentialed_rest_json(directory, source_record, url, *, timeout, send=None):
    """Keep missing credentials and unverified sessions out of anonymous transport."""
    options = await directory.source_selection.credentialed_rest_options(directory, source_record, url, timeout=timeout)
    api_base = directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    required_header = API_KEY_HEADERS.get(api_base, "authorization").lower()
    if not any(name.lower() == required_header and header_value for name, header_value in options["headers"].items()):
        return None, None, "provider_directory_credentials_unavailable", 0
    total_elapsed_ms = 0
    has_retried = False
    while True:
        if has_retried and send is None:
            try:
                await directory._pace_source_request(
                    source_record,
                    allow_census_defer=True,
                    ready=lambda: has_current_credentialed_rest_options(directory, options),
                )
            except CensusRequestDeferred:
                return None, None, CENSUS_REQUEST_DEFERRED_ERROR, total_elapsed_ms
        fetch_result = None
        if send is not None or has_current_credentialed_rest_options(directory, options):
            fetch_result = (
                await send(options)
                if send is not None
                else await send_authenticated_page(
                    directory, source_record, url, timeout=timeout, headers_by_name=options["headers"]
                )
            )
        if fetch_result is None:
            options = await directory.source_selection.credentialed_rest_options(
                directory, source_record, url, timeout=timeout
            )
            if not any(
                name.lower() == "authorization" and header_value for name, header_value in options["headers"].items()
            ):
                return None, None, "provider_directory_credentials_unavailable", total_elapsed_ms
            continue
        total_elapsed_ms += fetch_result[3]
        authorizations = [
            header_value
            for name, header_value in options["headers"].items()
            if name.lower() == "authorization" and header_value
        ]
        anthem_module = getattr(directory, "anthem", None)
        is_rejected_token = fetch_result[0] == 401 or bool(
            anthem_module is not None
            and anthem_module.is_invalid_token_response(fetch_result[0], fetch_result[1], api_base)
        )
        if not is_rejected_token or has_retried or len(authorizations) != 1:
            return directory._source_fetch_result_with_elapsed(fetch_result, total_elapsed_ms)
        options = await directory.source_selection.credentialed_rest_options(
            directory, source_record, url, rejected_authorization=authorizations[0], timeout=timeout
        )
        if not options or not any(
            name.lower() == "authorization" and header_value for name, header_value in options["headers"].items()
        ):
            return directory._source_fetch_result_with_elapsed(fetch_result, total_elapsed_ms)
        has_retried = True


async def fetch_source_candidate(directory, source_record, candidate_url, *, timeout, is_last_candidate):
    """Fetch one page-size candidate and report whether to try a smaller page."""
    if directory.current_version_census_contract(source_record) is not None:
        fetch_result, retry_count = await directory._fetch_current_version_census_json(
            source_record,
            candidate_url,
            timeout=timeout,
        )
        return fetch_result, False, retry_count
    empty_collection_retry_delays = directory._cigna_empty_collection_retry_delays(source_record, candidate_url)
    attempt_count = max(directory._source_fetch_retry_attempts(), len(empty_collection_retry_delays) + 1)
    total_elapsed_ms = 0
    retry_count = 0
    fetch_result = (None, None, "request_not_attempted", 0)
    for attempt_index in range(attempt_count):
        (
            fetch_result,
            should_try_smaller_page,
            should_retry_fetch,
            should_retry_empty_collection,
        ) = await directory._fetch_source_json_attempt(
            source_record,
            candidate_url,
            timeout=timeout,
            empty_collection_retry_delays=empty_collection_retry_delays,
        )
        status_code, fhir_payload, fetch_error, elapsed_ms = fetch_result
        total_elapsed_ms += elapsed_ms
        if should_try_smaller_page and not is_last_candidate:
            return directory._source_fetch_result_with_elapsed(fetch_result, total_elapsed_ms), True, retry_count
        if not should_retry_fetch or attempt_index + 1 >= attempt_count:
            break
        if (
            fetch_error
            in {CENSUS_REQUEST_DEFERRED_ERROR, "anthem_cooldown_deferred", highmark.EXPIRED_CONTINUATION_ERROR}
            or (status_code == 429 and healthpartners.is_source(directory, source_record))
            or should_defer_census_retry(directory, source_record, fhir_payload)
        ):
            break
        retry_count += 1
        await directory.asyncio.sleep(
            directory._source_fetch_attempt_delay(
                status_code,
                fhir_payload,
                attempt_index,
                empty_collection_retry_delays,
                should_retry_empty_collection,
                max_delay_seconds=retry_after_limit(directory, source_record),
            )
        )
    return directory._source_fetch_result_with_elapsed(fetch_result, total_elapsed_ms), False, retry_count


def baked_seed_rows(directory, *, source_query=None):
    """Share the static supplemental registry without resolving remote catalogs."""
    seed_rows = []
    metrics_by_catalog = {}
    for name, base, seed_loader in (
        ("anthem", directory.anthem.API_BASE, directory.anthem.seed_rows),
        (
            "health_partners_plans",
            directory.HEALTH_PARTNERS_PLANS_PROVIDER_DIRECTORY_BASE,
            directory._health_partners_plans_seed_rows,
        ),
        ("pacificsource", directory.pacificsource.API_BASE, directory.pacificsource.seed_rows),
        (
            "capital_blue_cross_products",
            "capital-blue-cross-public-directory",
            directory._capital_blue_cross_product_seed_rows,
        ),
        (
            "aetna_provider_directorydata",
            directory.AETNA_PROVIDER_DIRECTORY_DATA_BASE,
            directory._aetna_provider_directory_data_seed_rows,
        ),
        ("christus_health_plan", directory.christus.API_BASE, directory.christus.christus_seed_rows),
        ("mvp_health_care", directory.mvp.API_BASE, directory.mvp.seed_rows),
        ("kaiser", directory.kaiser.API_BASE, directory.kaiser.seed_rows),
        ("configured_sources", "provider-directory-supplemental-sources", configured_seed_rows),
        (
            "provider_directory_blockers",
            directory.PROVIDER_DIRECTORY_BLOCKER_REGISTRY_SOURCE,
            directory._provider_directory_blocker_seed_rows,
        ),
    ):
        catalog_rows = [
            seed_row for seed_row in seed_loader() if directory._is_seed_row_query_match(seed_row, source_query)
        ]
        seed_rows.extend(catalog_rows)
        metrics_by_catalog[name] = {"source": base, "rows": len(catalog_rows)}
    return seed_rows, metrics_by_catalog


def configured_seed_rows():
    """Load baked public source metadata through the existing seed pipeline."""
    from process.provider_directory_fhir import DEFAULT_RESOURCES

    path = Path(__file__).resolve().parents[1] / "specs/provider_directory_supplemental_sources.json"
    rows = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        raise ValueError("provider_directory_configured_sources_invalid")
    return [*rows, *highmark.seed_rows(DEFAULT_RESOURCES)]


def read_retest_results(
    path: Path,
) -> tuple[Any, list[Any]]:
    """Read and validate the outer shape of a retest report."""
    try:
        retest_document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"Provider Directory retest results could not be read from {path}: {exc}") from exc
    retest_results = retest_document.get("results") if isinstance(retest_document, dict) else retest_document
    if not isinstance(retest_results, list):
        raise RuntimeError(f"Provider Directory retest results at {path} must be a JSON object/list with results.")
    return retest_document, retest_results


def acquisition_blocked_reason(directory, source_record, requested_resource_types):
    """Return the catalog safety reason that forbids generic resource import."""
    source_id = directory._clean_text(source_record.get("source_id"))
    api_base = directory._canonical_base(source_record.get("api_base"))
    canonical_base = directory._canonical_base(source_record.get("canonical_api_base"))
    coverage_issue = directory.acquisition_coverage_blocked_reason(source_id, api_base, canonical_base)
    if coverage_issue is not None:
        return coverage_issue
    validation_status = (directory._clean_text(source_record.get("last_validated_status")) or "").lower()
    # A successful capability probe also matches the legacy credentialed workbook row.
    # Only the reviewed public identity can start a resource scan on this base.
    if validation_status == "shared_backend_unverified" or (
        american_health_advantage.API_BASE in (api_base, canonical_base)
        and source_id != american_health_advantage.SOURCE_ID
    ):
        return "shared_backend_unverified"
    has_partition_opt_in = directory._has_partition_configs_for_resources(
        source_record,
        requested_resource_types,
    )
    if directory.network_traversal.is_registered_origin(source_record):
        if not directory.network_traversal.is_source(source_record):
            return "network_snapshot_source_mismatch"
        if requested_resource_types is not None and set(requested_resource_types) != set(
            directory.network_traversal.RESOURCES
        ):
            return "network_snapshot_exact_resources_required"
        return None
    if directory._source_coverage_mode(source_record) == "probe_only" and not has_partition_opt_in:
        return "coverage_mode_probe_only"
    fully_enumerable_resources = directory._source_metadata(source_record).get(
        "provider_directory_fully_enumerable_resources"
    )
    if (
        isinstance(fully_enumerable_resources, list)
        and not fully_enumerable_resources
        and not has_partition_opt_in
        and not (
            (contract := directory.current_version_census_contract(source_record)) is not None
            and contract.is_server_issued_subset_v3
        )
    ):
        return "fully_enumerable_resources_empty"
    return None


def initial_import_decision(directory, source_record, requested_resource_types):
    """Return a fail-closed decision before probe and auth evaluation."""

    if not directory._canonical_base(source_record.get("api_base")):
        return directory.ResourceImportSourceDecision("source_import_skipped_missing_api_base", None, "", False, False)
    if directory.network_traversal.is_registered_origin(source_record) and (
        not directory.is_source_storage_required() or not requested_resource_types
    ):
        return directory.ResourceImportSourceDecision(
            "source_import_skipped_blocked_source", "network_snapshot_named_source_required", "", False, False
        )
    if (
        directory._is_manual_only_source(source_record)
        and directory.current_version_census_contract(source_record) is None
    ):
        return directory.ResourceImportSourceDecision("source_import_skipped_manual_only", None, "", False, False)
    blocked_reason = directory._resource_acquisition_blocked_reason(
        source_record,
        requested_resource_types,
    )
    if blocked_reason:
        return directory.ResourceImportSourceDecision(
            "source_import_skipped_blocked_source",
            blocked_reason,
            "",
            False,
            False,
        )
    return None


def selected_dataset_resources(directory, source_records, requested_resources):
    """Select the resource families eligible for this endpoint dataset."""
    source_record = directory._compatibility_storage_source(source_records)
    supported_resources = directory._source_supported_resource_types(source_record)
    fully_enumerable_resources = directory._source_fully_enumerable_resource_types(source_record)
    if directory.network_traversal.is_source(source_record):
        fully_enumerable_resources = set(directory.network_traversal.RESOURCES)
    subset_contract = directory.current_version_census_contract(source_record)
    if subset_contract is not None and subset_contract.is_server_issued_subset_v3:
        fully_enumerable_resources = None
    if directory._uses_alohr_graphql_connector(source_record):
        supported_resources = set(directory.ALOHR_GRAPHQL_RESOURCE_TYPES)
    unique_requested_resources = list(dict.fromkeys(requested_resources))
    eligible_resources = supported_resources
    if fully_enumerable_resources is not None:
        partition_resources = {
            resource_type
            for resource_type in directory._last_updated_partition_resource_configs(source_record)
            if resource_type in directory.DEFAULT_RESOURCES
            and directory._last_updated_partition_config(source_record, resource_type)[0] is not None
        }
        enumerable_resources = fully_enumerable_resources.union(partition_resources)
        eligible_resources = (
            enumerable_resources
            if eligible_resources is None
            else eligible_resources.intersection(enumerable_resources)
        )
    if eligible_resources is None:
        return unique_requested_resources
    return [resource_type for resource_type in unique_requested_resources if resource_type in eligible_resources]


_SINGLE_SOURCE_NORMALIZER_MODULES = (
    bcbs_mi,
    blue_kc,
    blue_shield_ca,
    caresource,
    centene,
    bcbs_ne,
    bcbs_idaho,
    medica,
    hmsa,
    bcbs_ri,
    countycare,
    cascade,
    uphp,
    nhpri,
    medmutual,
    upmc,
    premera,
    network_health_wi,
    priority_health,
    summacare,
    ucare,
    sentara_avmed,
    paramount,
    trillium,
    mclaren,
    alliant,
    empower,
)


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Dispatch source-scoped resource and fullUrl normalization before FHIR parsing."""
    if subject_token_fhir.insurer_for_source_id(source_id) is not None:
        return subject_token_fhir.normalize_resource_and_url(source_id, resource, resource_url)
    if carefirst.lob_for_source_id(source_id) is not None:
        return carefirst.normalize_resource_and_url(source_id, resource, resource_url)
    if source_id in capital_health_plan.SOURCE_IDS:
        return capital_health_plan.normalize_resource_and_url(source_id, resource, resource_url)
    for normalizer_module in _SINGLE_SOURCE_NORMALIZER_MODULES:
        if source_id == normalizer_module.SOURCE_ID:
            return normalizer_module.normalize_resource_and_url(source_id, resource, resource_url)
    return resource, resource_url


def normalize_resource_and_acquisition(
    directory,
    source_id: str,
    resource_by_field: dict[str, Any],
    resource_url: str | None,
    acquisition: Any,
) -> tuple[dict[str, Any], str | None, Any]:
    """Normalize resource payload, URL, and matching acquisition self_url together."""
    raw_resource_url = resource_url
    normalized_resource, normalized_url = normalize_resource_and_url(source_id, resource_by_field, resource_url)
    if (
        acquisition is not None
        and normalized_url != raw_resource_url
        and acquisition.self_url is not None
        and acquisition.self_url == directory._clean_text(raw_resource_url)
    ):
        acquisition = directory.replace(acquisition, self_url=normalized_url)
    return normalized_resource, normalized_url, acquisition


def uses_synthetic_position_guard(directory, api_base: str | None) -> bool:
    """Return whether an endpoint requires synthetic page-identity and resume guards."""
    return api_base in (
        directory.FHIR_SYNTHETIC_SKIP_PAGINATION_BASES
        | directory.FHIR_SYNTHETIC_OFFSET_PAGINATION_BASES
        | directory.FHIR_SYNTHETIC_ROW_OFFSET_PAGINATION_BASES
        | {bcbs_minnesota.API_BASE}
    )


def uses_synthetic_pagination(directory, api_base: str | None) -> bool:
    """Return whether an endpoint ignores advertised next links for synthetic position pages."""
    return api_base in (
        directory.FHIR_SYNTHETIC_SKIP_PAGINATION_BASES
        | directory.FHIR_SYNTHETIC_OFFSET_PAGINATION_BASES
        | directory.FHIR_SYNTHETIC_ROW_OFFSET_PAGINATION_BASES
    )


def synthetic_pagination_next_url(directory, source_record: dict[str, Any], current_url: str, entry_count: int):
    """Advance the configured synthetic skip, page-index, or row-offset cursor."""
    api_base = directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    if api_base in directory.FHIR_SYNTHETIC_SKIP_PAGINATION_BASES:
        return directory._synthetic_skip_pagination_next_url(source_record, current_url, entry_count)
    if api_base in directory.FHIR_SYNTHETIC_OFFSET_PAGINATION_BASES:
        return directory._synthetic_offset_pagination_next_url(source_record, current_url, entry_count)
    return summacare.next_page_url(directory, source_record, current_url, entry_count)


def synthetic_checkpoint_strategy(directory, canonical_api_base: str | None) -> str | None:
    """Return the durable checkpoint strategy version for synthetic position endpoints."""
    if canonical_api_base in directory.FHIR_SYNTHETIC_SKIP_PAGINATION_BASES:
        return directory.SYNTHETIC_POSITION_PAGINATION_STRATEGY_VERSION
    if canonical_api_base in directory.FHIR_SYNTHETIC_OFFSET_PAGINATION_BASES:
        return directory.NETSMART_PAGE_INDEX_PAGINATION_STRATEGY_VERSION
    if canonical_api_base in directory.FHIR_SYNTHETIC_ROW_OFFSET_PAGINATION_BASES:
        return directory.SYNTHETIC_ROW_OFFSET_PAGINATION_STRATEGY_VERSION
    return None


def is_empty_self_cursor_base(canonical_api_base: str | None) -> bool:
    """Stop cursorMark scans cleanly when a terminal empty page echoes its own request cursor."""
    return canonical_api_base in {molina.API_BASE, bcbs_ma.API_BASE, blue_kc.API_BASE}


def resolved_source_next_url(api_base: str | None, current_url: str, next_link: str) -> str | None:
    """Resolve source-specific continuation links before generic urljoin normalization."""
    if api_base == humana.API_BASE:
        return humana.next_url(current_url, next_link)
    if carefirst.is_api_base(api_base):
        assert api_base is not None
        return carefirst.resolved_next_url(api_base, current_url, next_link)
    if api_base == blue_shield_ca.API_BASE:
        return blue_shield_ca.resolved_next_url(api_base, current_url, next_link)
    if api_base == centene.API_BASE:
        resolved_centene_next = centene.resolved_next_url(api_base, current_url, next_link)
        if resolved_centene_next is None:
            raise ValueError("untrusted_pagination_link")
        return resolved_centene_next
    if api_base == blue_kc.API_BASE:
        return blue_kc.resolved_next_url(current_url, next_link)
    if api_base == medica.API_BASE:
        return medica.resolved_next_url(api_base, current_url, next_link)
    if api_base == medmutual.API_BASE:
        return medmutual.resolved_next_url(api_base, current_url, next_link)
    if api_base == premera.API_BASE:
        return premera.resolved_next_url(api_base, current_url, next_link)
    if sentara_avmed.is_api_base(api_base):
        return sentara_avmed.resolved_next_url(api_base, current_url, next_link)
    if api_base == paramount.API_BASE:
        return paramount.resolved_next_url(api_base, current_url, next_link)
    if subject_token_fhir.is_api_base(api_base):
        assert api_base is not None
        return subject_token_fhir.resolved_next_url(api_base, current_url, next_link)
    if api_base == christus.API_BASE:
        return christus.resolved_christus_next_url(current_url, urllib.parse.urljoin(current_url, next_link))
    if _is_amerihealth_caritas_api_base(api_base):
        assert api_base is not None
        return _resolved_amerihealth_caritas_next_url(api_base, current_url, next_link)
    return None


def _is_amerihealth_caritas_api_base(api_base: str | None) -> bool:
    """Return whether api_base targets an AmeriHealth Caritas plan provider-api gateway."""
    if not api_base:
        return False
    parsed_base = urllib.parse.urlsplit(api_base)
    if parsed_base.scheme.lower() != "https" or parsed_base.netloc.lower() != "api-ext.amerihealthcaritas.com":
        return False
    segments = [part for part in parsed_base.path.split("/") if part]
    return len(segments) == 2 and segments[1].lower() == "provider-api"


def _resolved_amerihealth_caritas_next_url(api_base: str, current_url: str, next_link: str) -> str:
    """Rewrite same-host /v1/fhir/ continuations onto the plan's /<code>/provider-api base."""
    resolved_url = urllib.parse.urljoin(current_url, next_link)
    base_parts = urllib.parse.urlsplit(api_base)
    next_parts = urllib.parse.urlsplit(resolved_url)
    internal_prefix = "/v1/fhir/"
    if (
        next_parts.scheme.lower() == base_parts.scheme.lower()
        and next_parts.netloc.lower() == base_parts.netloc.lower()
        and next_parts.path.startswith(internal_prefix)
    ):
        resource_suffix = next_parts.path[len(internal_prefix) :]
        rewritten_path = f"{base_parts.path.rstrip('/')}/{resource_suffix}"
        return next_parts._replace(path=rewritten_path).geturl()
    return resolved_url


def is_expired_continuation_outcome(
    directory: Any,
    status_code: int | None,
    fetch_error: str | None,
    request_url: str,
) -> bool:
    """Identify HTTP 200 expired-cursor responses that require a clean collection restart."""
    if status_code != 200:
        return False
    if fetch_error == directory.RESOURCE_SEARCH_OPERATION_OUTCOME_ERROR and directory._is_url_within_api_base(
        request_url, directory.CIGNA_PROVIDER_DIRECTORY_BASE
    ):
        return True
    if (
        fetch_error == highmark.EXPIRED_CONTINUATION_ERROR
        and directory._canonical_base(request_url) in highmark.API_BASES
    ):
        return True
    return bool(
        fetch_error == medmutual.EXPIRED_CONTINUATION_ERROR
        and directory._is_url_within_api_base(request_url, medmutual.API_BASE)
    )


_NETWORK_INDEX_FIELDS = ("source_record", "resource_type", "model", "checkpoint_context", "resume_state")


async def dispatch_resource_scan(directory, *, is_anthem_source: bool, **request_fields: Any) -> Any:
    """Prepare CareFirst/Paramount network indexes and route partitioned checkpoint scans."""
    for indexed_source in (carefirst, priority_health, paramount):  # each prepares its network index first
        if indexed_source.is_source(directory, request_fields["source_record"]):
            blocked = await indexed_source.prepare_network_index(
                directory, **{field: request_fields[field] for field in _NETWORK_INDEX_FIELDS}
            )
            if blocked is not None:
                return blocked
    if blue_shield_ca.is_source(directory, request_fields["source_record"]):
        from process import provider_directory_blue_shield_ca_partition as bsca_partition

        return await bsca_partition.maybe_fetch_resource_rows(directory, **request_fields)
    if centene.is_source(directory, request_fields["source_record"]):
        from process import provider_directory_centene_partition as centene_partition

        return await centene_partition.maybe_fetch_resource_rows(directory, **request_fields)
    if paramount.is_source(directory, request_fields["source_record"]):
        from process import provider_directory_paramount_partition as paramount_partition

        return await paramount_partition.maybe_fetch_resource_rows(directory, **request_fields)
    if medica.is_source(directory, request_fields["source_record"]):
        from process import provider_directory_medica_partition as medica_partition

        return await medica_partition.maybe_fetch_resource_rows(directory, **request_fields)
    if premera.is_source(directory, request_fields["source_record"]):
        from process import provider_directory_premera_partition as premera_partition

        return await premera_partition.maybe_fetch_resource_rows(directory, **request_fields)
    if excellus.is_source(directory, request_fields["source_record"]):
        return await excellus_partition.maybe_fetch_partitioned(
            directory, excellus_partition.ExcellusPartitionRequest(**request_fields)
        )
    if univera.is_source(directory, request_fields["source_record"]):
        return await excellus_partition.maybe_fetch_partitioned(
            directory,
            excellus_partition.ExcellusPartitionRequest(**request_fields),
            profile=univera.PROFILE,
        )
    if upmc.is_source(directory, request_fields["source_record"]):
        return await upmc_bulk.maybe_fetch_resource_rows(directory, **request_fields)
    if subject_token_fhir.is_source(directory, request_fields["source_record"]):
        from process import provider_directory_subject_token_partition as subject_token_partition

        return await subject_token_partition.maybe_fetch_resource_rows(directory, **request_fields)
    return await bcbs_mi.dispatch_partitioned(directory, is_anthem_source=is_anthem_source, **request_fields)


def _idaho_medicaid_provider_directory_override(
    directory,
    seed_row_by_field: dict[str, Any],
) -> dict[str, Any]:
    """Build the Idaho Medicaid override preserving legacy source identity."""
    return {
        "api_base": directory.IDAHO_MEDICAID_PROVIDER_DIRECTORY_BASE,
        "canonical_api_base": directory.IDAHO_MEDICAID_PROVIDER_DIRECTORY_BASE,
        "source_identity_api_base": directory.IDAHO_MEDICAID_LEGACY_PROVIDER_DIRECTORY_BASE,
        "requires_registration": False,
        "auth_type": "none",
        "last_validated_status": "valid",
        "endpoints": directory._source_override_endpoint_fields(directory.IDAHO_MEDICAID_PROVIDER_DIRECTORY_BASE),
        "metadata": {
            "provider_directory_override": "idaho_medicaid_public_providerdirectory",
            "provider_directory_override_reason": (
                "Idaho Medicaid serves its live public R4 Provider Directory on api-ida-prd.safhir.io "
                "while retaining source identity from the legacy CMS SMA catalog host."
            ),
            "provider_directory_previous_api_base": directory._clean_text(seed_row_by_field.get("api_base")),
            "provider_directory_confirmed_base": directory.IDAHO_MEDICAID_PROVIDER_DIRECTORY_BASE,
            "provider_directory_confirmed_metadata_url": (
                f"{directory.IDAHO_MEDICAID_PROVIDER_DIRECTORY_BASE}/metadata"
            ),
            "provider_directory_supported_resources": list(directory.DEFAULT_RESOURCES),
        },
    }


def _wyoming_medicaid_provider_directory_override(
    directory,
    seed_row_by_field: dict[str, Any],
) -> dict[str, Any]:
    """Serialize Wyoming Medicaid resource scans to avoid concurrent HAPI cursor eviction."""
    return {
        "api_base": directory.WYOMING_PROVIDER_DIRECTORY_BASE,
        "canonical_api_base": directory.WYOMING_PROVIDER_DIRECTORY_BASE,
        "requires_registration": False,
        "auth_type": "none",
        "last_validated_status": "valid",
        "endpoints": directory._source_override_endpoint_fields(directory.WYOMING_PROVIDER_DIRECTORY_BASE),
        "metadata": {
            "provider_directory_override": "wyoming_medicaid_public_providerdirectory",
            "provider_directory_override_reason": (
                "Wyoming Medicaid serves public R4 Provider Directory collections whose opaque "
                "HAPI _getpages cursors require sequential single-collection traversal."
            ),
            "provider_directory_previous_api_base": directory._clean_text(seed_row_by_field.get("api_base")),
            "provider_directory_confirmed_base": directory.WYOMING_PROVIDER_DIRECTORY_BASE,
            "provider_directory_confirmed_metadata_url": (f"{directory.WYOMING_PROVIDER_DIRECTORY_BASE}/metadata"),
            "provider_directory_supported_resources": list(directory.DEFAULT_RESOURCES),
            "provider_directory_expected_nonempty_resources": sorted(directory.STATE_EXPECTED_NONEMPTY_RESOURCES),
            "provider_directory_resource_scan_concurrency": 1,
        },
    }


def _seven_resource_state_override(
    directory,
    seed_row_by_field: dict[str, Any],
    *,
    api_base: str,
    metadata_url: str,
    override_name: str,
    state_label: str,
    last_validated_status: str | None = None,
) -> dict[str, Any]:
    """Build a public seven-resource state Medicaid Provider Directory override."""
    override_by_field: dict[str, Any] = {
        "api_base": api_base,
        "canonical_api_base": api_base,
        "requires_registration": False,
        "auth_type": "none",
        "endpoints": directory._source_override_endpoint_fields(api_base),
        "metadata": {
            "provider_directory_override": override_name,
            "provider_directory_override_reason": (
                f"{state_label} publishes public Provider Directory FHIR metadata and resource bundles; "
                "seed rows can retain stale OAuth/SMART labels."
            ),
            "provider_directory_previous_api_base": directory._clean_text(seed_row_by_field.get("api_base")),
            "provider_directory_confirmed_base": api_base,
            "provider_directory_confirmed_metadata_url": metadata_url,
            "provider_directory_supported_resources": list(directory.PUBLIC_DIRECTORY_SEVEN_RESOURCES),
            "provider_directory_expected_nonempty_resources": sorted(directory.STATE_EXPECTED_NONEMPTY_RESOURCES),
        },
    }
    if last_validated_status is not None:
        override_by_field["last_validated_status"] = last_validated_status
    return override_by_field


def state_public_provider_directory_override(
    directory,
    seed_row_by_field: dict[str, Any],
) -> dict[str, Any] | None:
    """Normalize public state Medicaid Provider Directory seed rows to confirmed live bases."""
    api_base = directory._canonical_base(seed_row_by_field.get("api_base"))
    if api_base == directory.TMHP_PROVIDER_DIRECTORY_BASE:
        return _seven_resource_state_override(
            directory,
            seed_row_by_field,
            api_base=directory.TMHP_PROVIDER_DIRECTORY_BASE,
            metadata_url=directory.TMHP_PROVIDER_DIRECTORY_METADATA_URL,
            override_name="tmhp_public_providerdirectory",
            state_label="Texas TMHP",
            last_validated_status="valid",
        )
    if api_base == directory.NEBRASKA_DHHS_PROVIDER_DIRECTORY_BASE:
        return _seven_resource_state_override(
            directory,
            seed_row_by_field,
            api_base=directory.NEBRASKA_DHHS_PROVIDER_DIRECTORY_BASE,
            metadata_url=directory.NEBRASKA_DHHS_PROVIDER_DIRECTORY_METADATA_URL,
            override_name="nebraska_dhhs_public_providerdirectory",
            state_label="Nebraska DHHS",
        )
    normalized_idaho_base = directory._canonical_base(directory._resource_or_metadata_parent_base(api_base) or api_base)
    if normalized_idaho_base in {
        directory.IDAHO_MEDICAID_LEGACY_PROVIDER_DIRECTORY_BASE,
        directory.IDAHO_MEDICAID_PROVIDER_DIRECTORY_BASE,
    }:
        return _idaho_medicaid_provider_directory_override(directory, seed_row_by_field)
    if api_base == directory.WYOMING_PROVIDER_DIRECTORY_BASE:
        return _wyoming_medicaid_provider_directory_override(directory, seed_row_by_field)
    return None
