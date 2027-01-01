# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Declarative control-plane adapter, family, and policy metadata for importers."""

from __future__ import annotations

import importlib
from collections.abc import Callable
from typing import Any, Literal

from .catalog import (
    STATE_PROFILE_CANCELABLE_IMPORTERS,
    STATE_PROFILE_JOB_ADAPTERS,
    STATE_PROFILE_PROVIDER_IMPORTERS,
    WORKER_DEFS,
    WORKER_DEFS_BY_NAME,
)
from .spec import ControlImporterDef, WorkerSpec

ImporterFamily = Literal["mrf", "claims", "provider", "pharmacy", "geo", "reference", "other"]


def _registry_worker(
    slug: str,
    worker_class: str,
    target_module: str,
    job_prefix: str,
) -> ControlImporterDef:
    return ControlImporterDef(
        slug=slug,
        family="other",
        worker_class=worker_class,
        payload="control_wrapped",
        target_module=target_module,
        target_function="control_start",
        job_prefix=job_prefix,
        cancelable=True,
        all_status_idempotency=True,
        expose_function_in_registry=True,
    )


def _projection_worker(
    slug: str,
    target_module: str,
    target_function: str,
    *,
    payload: str = "control_wrapped_kwargs",
) -> ControlImporterDef:
    return ControlImporterDef(
        slug=slug,
        family="mrf",
        worker_class="PTGCandidateAudit",
        payload=payload,
        target_module=target_module,
        target_function=target_function,
        job_prefix=slug.replace("-", "_"),
        all_status_idempotency=True,
    )


def _lifecycle_importer(
    slug: str,
    family: ImporterFamily,
    worker_class: str,
    target_module: str,
    *,
    can_cancel: bool = False,
    job_prefix: str | None = None,
    should_run_shutdown: bool = True,
) -> ControlImporterDef:
    return ControlImporterDef(
        slug=slug,
        family=family,
        worker_class=worker_class,
        payload="control_wrapped",
        target_module=target_module,
        target_function="process_data",
        run_shutdown=should_run_shutdown,
        job_prefix=job_prefix,
        cancelable=can_cancel,
    )


def _wrapped_importer(
    slug: str,
    family: ImporterFamily,
    worker_class: str,
    target_module: str,
    target_function: str,
    *,
    payload: str = "control_wrapped",
    can_cancel: bool = False,
    job_prefix: str | None = None,
) -> ControlImporterDef:
    return ControlImporterDef(
        slug=slug,
        family=family,
        worker_class=worker_class,
        payload=payload,
        target_module=target_module,
        target_function=target_function,
        job_prefix=job_prefix,
        cancelable=can_cancel,
    )


def _custom_importer(
    slug: str,
    family: ImporterFamily,
    worker_class: str,
    function: str,
    payload: str,
    *,
    can_cancel: bool = False,
    job_prefix: str | None = None,
) -> ControlImporterDef:
    return ControlImporterDef(
        slug=slug,
        family=family,
        worker_class=worker_class,
        function=function,
        payload=payload,
        job_prefix=job_prefix,
        cancelable=can_cancel,
    )


CONTROL_IMPORTER_DEFS: tuple[ControlImporterDef, ...] = (
    # Projection and serving-artifact builders on PTGCandidateAudit
    _projection_worker(
        "plan-pricing-code-projection",
        "api.plan_pricing_code_build",
        "control_start",
        payload="control_wrapped",
    ),
    _projection_worker(
        "ptg-provider-membership-projection",
        "api.ptg_provider_membership_build",
        "build_provider_membership_projection",
    ),
    _projection_worker(
        "plan-pricing-em-attribution",
        "api.plan_pricing_em_attribution",
        "build_plan_pricing_em_attribution",
    ),
    _projection_worker(
        "plan-pricing-projection",
        "api.plan_pricing_projection",
        "build_plan_pricing_projection",
    ),
    _projection_worker(
        "plan-pricing-prewarm",
        "api.plan_pricing_prewarm",
        "prewarm_plan_pricing",
    ),
    _projection_worker(
        "plan-pricing-em-distance",
        "api.plan_pricing_em_distance_build",
        "build_plan_pricing_em_distance",
    ),
    # Registry source and publication workers
    _registry_worker(
        "registry-source-check",
        "RegistrySourceCheck",
        "process.registry_source_check",
        "registry_source_check",
    ),
    _registry_worker(
        "registry-fhir-catalog-sync",
        "RegistryFHIRCatalogSync",
        "process.registry_fhir_catalog_worker",
        "registry_fhir_catalog_sync",
    ),
    _registry_worker(
        "registry-ptg-source-worker",
        "RegistryPTGSource",
        "process.registry_ptg_source_worker",
        "registry_ptg_source",
    ),
    _registry_worker(
        "registry-aca-source-worker",
        "RegistryACASource",
        "process.registry_aca_source_worker",
        "registry_aca_source",
    ),
    _registry_worker(
        "registry-publication-worker",
        "PTGCandidateAudit",
        "process.registry_publication_worker",
        "registry_publication",
    ),
    _registry_worker(
        "registry-cms-source-worker",
        "RegistryCMSSource",
        "process.registry_cms_source_worker",
        "registry_cms_source",
    ),
    # MRF / PTG / Hospital pricing
    _custom_importer("ptg", "mrf", "PTG", "ptg_control_start", "ptg_control", can_cancel=True, job_prefix="ptg_start"),
    _wrapped_importer(
        "ptg-candidate-audit",
        "mrf",
        "PTGCandidateAudit",
        "process.ptg_candidate_audit",
        "main",
        payload="control_wrapped_kwargs",
        can_cancel=True,
        job_prefix="ptg_candidate_audit",
    ),
    _custom_importer("mrf", "mrf", "MRF", "init_file", "test_mode"),
    _wrapped_importer(
        "mrf-source-discovery",
        "mrf",
        "MRFSourceDiscovery",
        "process.mrf_source_discovery",
        "main",
        payload="control_wrapped_kwargs",
        can_cancel=True,
    ),
    _lifecycle_importer(
        "hospital-prices",
        "mrf",
        "HospitalPrices",
        "process.hospital_prices",
        can_cancel=True,
        job_prefix="hospital_prices_start",
        should_run_shutdown=False,
    ),
    # Claims
    _custom_importer(
        "claims-pricing", "claims", "ClaimsPricing", "claims_pricing_start", "run_import", job_prefix="claims_start"
    ),
    _custom_importer(
        "claims-procedures",
        "claims",
        "ClaimsPricing",
        "claims_pricing_start",
        "run_import",
        job_prefix="claims_procedures_start",
    ),
    _custom_importer(
        "drug-claims", "claims", "DrugClaims", "drug_claims_start", "run_import", job_prefix="drug_claims_start"
    ),
    # Reference & terminology
    _wrapped_importer(
        "code-sets",
        "reference",
        "CodeSets",
        "process.code_sets",
        "main",
        payload="control_wrapped_kwargs",
        job_prefix="code_sets_start",
    ),
    _wrapped_importer(
        "ms-drg",
        "reference",
        "MSDRG",
        "process.ms_drg",
        "managed_main",
        can_cancel=True,
    ),
    _wrapped_importer(
        "clinical-reference",
        "reference",
        "ClinicalReference",
        "process.clinical_reference",
        "main",
        payload="control_wrapped_kwargs",
        can_cancel=True,
    ),
    _wrapped_importer(
        "terminology-synonyms",
        "reference",
        "TerminologySynonyms",
        "process.terminology_synonyms",
        "main",
        payload="control_wrapped_kwargs",
    ),
    _wrapped_importer(
        "plan-attributes",
        "reference",
        "Attributes",
        "process.attributes",
        "plan_attributes_control_start",
    ),
    # Geo & addresses
    _wrapped_importer("geo", "geo", "Geo", "process.geo_import", "main", payload="control_wrapped_kwargs"),
    _wrapped_importer(
        "geo-census",
        "geo",
        "GeoCensus",
        "process.geo_census_import",
        "load_geo_census_lookup",
        payload="control_wrapped_kwargs",
    ),
    _lifecycle_importer(
        "places-zcta", "geo", "PlacesZcta", "process.places_zcta", can_cancel=True, job_prefix="places_zcta_start"
    ),
    _lifecycle_importer("lodes", "geo", "LODES", "process.lodes"),
    _lifecycle_importer("openaddresses", "geo", "OpenAddresses", "process.openaddresses", can_cancel=True),
    # Pharmacy
    _custom_importer(
        "partd-formulary-network", "pharmacy", "PartDFormularyNetwork", "partd_formulary_network_start", "run_import"
    ),
    _custom_importer("pharmacy-license", "pharmacy", "PharmacyLicense", "pharmacy_license_start", "run_import"),
    _lifecycle_importer("pharmacy-economics", "pharmacy", "PharmacyEconomics", "process.pharmacy_economics"),
    # Provider
    _lifecycle_importer("npi", "provider", "NPI", "process.npi", can_cancel=True, job_prefix="npi_start"),
    _lifecycle_importer("nucc", "provider", "NUCC", "process.nucc", can_cancel=True, job_prefix="nucc_start"),
    _custom_importer(
        "provider-quality",
        "provider",
        "ProviderQuality",
        "provider_quality_start",
        "run_import",
        job_prefix="provider_quality_start",
    ),
    _lifecycle_importer("cms-doctors", "provider", "CMSDoctors", "process.cms_doctors", can_cancel=True),
    _lifecycle_importer("cms-npd", "provider", "CMSNPD", "process.cms_npd_typed_worker", should_run_shutdown=False),
    _lifecycle_importer("provider-enrichment", "provider", "ProviderEnrichment", "process.provider_enrichment"),
    _lifecycle_importer(
        "provider-directory-fhir",
        "provider",
        "ProviderDirectoryFHIR",
        "process.provider_directory_fhir",
        can_cancel=True,
        job_prefix="provider_directory_start",
    ),
    _lifecycle_importer("entity-address-unified", "provider", "EntityAddressUnified", "process.entity_address_unified"),
    _wrapped_importer(
        "address-archive-v2-migrate",
        "provider",
        "AddressArchive",
        "process.address_archive_migration",
        "process_data",
        can_cancel=True,
    ),
    _wrapped_importer(
        "address-formatted-address",
        "provider",
        "AddressArchive",
        "process.address_formatted_address",
        "process_address_formatted_address",
        can_cancel=True,
    ),
    _wrapped_importer(
        "address-numeric-grid-alias",
        "provider",
        "AddressArchive",
        "process.address_numeric_grid_alias_worker",
        "process_data",
        can_cancel=True,
    ),
    _wrapped_importer(
        "address-strict-source-backfill",
        "provider",
        "AddressArchive",
        "process.address_numeric_grid_alias_worker",
        "process_address_strict_source_backfill",
        can_cancel=True,
    ),
    _wrapped_importer(
        "address-numeric-grid-alias-revoke",
        "provider",
        "AddressArchive",
        "process.address_numeric_grid_alias_worker",
        "process_address_numeric_grid_alias_revoke",
        can_cancel=True,
    ),
    # Other lifecycle importers
    _lifecycle_importer("medicare-enrollment", "other", "MedicareEnrollment", "process.medicare_enrollment"),
    _lifecycle_importer("facility-anchors", "other", "FacilityAnchors", "process.facility_anchors"),
    _lifecycle_importer("cms-star-ratings", "other", "CMSStarRatings", "process.cms_star_ratings"),
    ControlImporterDef(
        slug="custom-network-csv",
        family="provider",
        worker_class="CustomNetworkCSV",
        payload="control_wrapped",
        target_module="process.custom_network_csv_worker",
        target_function="run_custom_network_csv_job",
        job_prefix="custom_network_csv",
        all_status_idempotency=True,
    ),
)


def _adapter_dict_from_def(importer_def: ControlImporterDef) -> dict[str, Any]:
    worker_def = WORKER_DEFS_BY_NAME[importer_def.worker_class]
    adapter: dict[str, Any] = {
        "queue": worker_def.queue_name,
        "function": importer_def.function,
        "payload": importer_def.payload,
    }
    if importer_def.target_module is not None:
        adapter["target_module"] = importer_def.target_module
    if importer_def.target_function is not None:
        adapter["target_function"] = importer_def.target_function
    if importer_def.run_shutdown:
        adapter["run_shutdown"] = True
    adapter["job_prefix"] = importer_def.job_prefix or f"{importer_def.slug.replace('-', '_')}_start"
    return adapter


def build_single_job_adapters() -> dict[str, dict[str, Any]]:
    """Build the control-plane single-job ARQ adapter map from the declarative registry."""
    adapters: dict[str, dict[str, Any]] = {
        importer_def.slug: _adapter_dict_from_def(importer_def) for importer_def in CONTROL_IMPORTER_DEFS
    }
    for slug, profile_adapter in STATE_PROFILE_JOB_ADAPTERS.items():
        adapters[slug] = {
            **profile_adapter,
            "job_prefix": profile_adapter.get("job_prefix") or f"{slug.replace('-', '_')}_start",
        }
    return adapters


CANCELABLE_IMPORTERS: frozenset[str] = frozenset(
    {
        *(importer_def.slug for importer_def in CONTROL_IMPORTER_DEFS if importer_def.cancelable),
        *STATE_PROFILE_CANCELABLE_IMPORTERS,
    }
)

ALL_STATUS_IDEMPOTENCY_IMPORTERS: frozenset[str] = frozenset(
    importer_def.slug for importer_def in CONTROL_IMPORTER_DEFS if importer_def.all_status_idempotency
)

REGISTRY_EXPOSED_FUNCTION_IMPORTERS: frozenset[str] = frozenset(
    importer_def.slug for importer_def in CONTROL_IMPORTER_DEFS if importer_def.expose_function_in_registry
)

IMPORTER_FAMILY_BY_SLUG: dict[str, str] = {
    **{slug: "provider" for slug in STATE_PROFILE_PROVIDER_IMPORTERS},
    **{importer_def.slug: importer_def.family for importer_def in CONTROL_IMPORTER_DEFS},
}


def importer_family(importer: str) -> str:
    """Return the logical control-plane family for an importer slug."""
    return IMPORTER_FAMILY_BY_SLUG.get(importer, "other")


START_WORKERS: tuple[WorkerSpec, ...] = tuple(
    WorkerSpec(worker.queue_name, f"process.{worker.class_name}", worker.importers, role=worker.role)
    for worker in WORKER_DEFS
    if worker.include_in_control and worker.role == "start"
)

FINISH_WORKERS: tuple[WorkerSpec, ...] = tuple(
    WorkerSpec(worker.queue_name, f"process.{worker.class_name}", worker.importers, role=worker.role)
    for worker in WORKER_DEFS
    if worker.include_in_control and worker.role == "finish"
)

CONTROL_WORKERS: tuple[WorkerSpec, ...] = (*START_WORKERS, *FINISH_WORKERS)
WORKERS_BY_QUEUE: dict[str, WorkerSpec] = {spec.queue: spec for spec in CONTROL_WORKERS}
WORKERS_BY_CLASS: dict[str, WorkerSpec] = {spec.worker_class: spec for spec in CONTROL_WORKERS}


def _build_workers_by_importer_role(workers: tuple[WorkerSpec, ...]) -> dict[tuple[str, str], WorkerSpec]:
    by_importer_role: dict[tuple[str, str], WorkerSpec] = {}
    for spec in workers:
        for importer in spec.importers:
            by_importer_role.setdefault((importer, spec.role), spec)
    return by_importer_role


WORKERS_BY_IMPORTER_ROLE: dict[tuple[str, str], WorkerSpec] = _build_workers_by_importer_role(CONTROL_WORKERS)

FINISH_FUNCTION_REFS: dict[str, tuple[str, str]] = {
    "claims-pricing": ("process.claims_pricing", "finish_main"),
    "claims-procedures": ("process.claims_pricing", "finish_main"),
    "drug-claims": ("process.drug_claims", "finish_main"),
    "provider-quality": ("process.provider_quality", "finish_main"),
    "partd-formulary-network": ("process.partd_formulary_network", "finish_main"),
    "pharmacy-license": ("process.pharmacy_license", "finish_main"),
    "mrf": ("process.initial", "finish_main"),
}


def resolve_finish_function(importer: str) -> Callable[..., Any]:
    """Lazily import and return the control-plane finalize entrypoint for an importer."""
    ref = FINISH_FUNCTION_REFS.get(importer)
    if ref is None:
        raise ValueError(f"importer does not support finalize: {importer}")
    module_name, attr_name = ref
    return getattr(importlib.import_module(module_name), attr_name)
