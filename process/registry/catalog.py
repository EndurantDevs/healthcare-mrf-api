# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Single declarative catalog for importer workers, profiles, and CLI commands."""

from __future__ import annotations

from typing import Any

from .spec import ProfileImporterDef, StopCommandDef, WorkerDef, WorkerFuncRef, state_profile_spec

PROVIDER_DIRECTORY_MIN_JOB_TIMEOUT_SECONDS = 144 * 60 * 60

_CONTROL_SINGLE = WorkerFuncRef("process", "control_single_job_start")
_PTG_CONTROL = WorkerFuncRef("process.ptg_control", "ptg_control_start", max_tries=1, use_job_timeout=True)
_DB_STARTUP = ("process.ext.utils", "db_startup")

PROFILE_IMPORTERS: tuple[ProfileImporterDef, ...] = (
    state_profile_spec(
        "florida-mqa",
        "Florida MQA",
        "FloridaMQAProfile",
        module="process.florida_mqa_profile",
        resource_tier=None,
        entrypoint=("process_data", "control_wrapped_kwargs"),
        can_cancel=False,
    ),
    state_profile_spec(
        "massachusetts-borim", "Massachusetts BORIM", "MassachusettsBORIMProfile", resource_tier="compact"
    ),
    state_profile_spec("kentucky-kbml", "Kentucky KBML", "KentuckyKBMLProfile", resource_tier="compact"),
    state_profile_spec("tennessee-tdh", "Tennessee TDH", "TennesseeTDHProfile", resource_tier="large"),
    state_profile_spec("rhode-island-doh", "Rhode Island DOH", "RhodeIslandDOHProfile", resource_tier="compact"),
    state_profile_spec(
        "new-york-nypp",
        "New York Physician Profile",
        "NewYorkNYPPProfile",
        resource_tier=None,
        timeout_env=("HLTHPRT_NYPP_DEADLINE_SECONDS", 300),
    ),
    state_profile_spec("illinois-idfpr", "Illinois IDFPR", "IllinoisIDFPRProfile", resource_tier="compact"),
    state_profile_spec("texas-tmb", "Texas Medical Board", "TexasTMBProfile"),
    state_profile_spec("washington-doh", "Washington DOH", "WashingtonDOHProfile"),
    state_profile_spec("connecticut-dcp", "Connecticut DPH/DCP", "ConnecticutDCPProfile"),
    state_profile_spec("colorado-dora", "Colorado DORA", "ColoradoDORAProfile"),
    state_profile_spec("virginia-bom", "Virginia Board of Medicine", "VirginiaBOMProfile"),
    state_profile_spec("new-jersey-njhcp", "New Jersey NJHCP", "NewJerseyNJHCPProfile"),
    state_profile_spec("maryland-mbp", "Maryland Board of Physicians", "MarylandMBPProfile"),
    state_profile_spec("alabama-albme", "Alabama ALBME", "AlabamaALBMEProfile"),
    state_profile_spec("delaware-dpr", "Delaware DPR", "DelawareDPRProfile"),
    state_profile_spec("oregon-omb", "Oregon OMB", "OregonOMBProfile"),
    state_profile_spec("kansas-ksbha", "Kansas KSBHA", "KansasKSBHAProfile"),
    ProfileImporterDef(
        slug="cms-order-referring",
        source_key="cms-order-referring",
        display_name="CMS Order & Referring",
        worker_class="CMSOrderReferring",
        module="process.cms_order_referring",
        cli_attr="cms_order_referring_profile",
        k8s_resource_tier="standard",
    ),
    ProfileImporterDef(
        slug="cms-open-payments-trials",
        source_key="cms-open-payments-trials",
        display_name="CMS Open Payments Clinical Trials",
        worker_class="CMSOpenPaymentsTrials",
        module="process.cms_open_payments_trials",
        cli_attr="cms_open_payments_trials_profile",
        k8s_resource_tier="standard",
    ),
)

PROFILE_JOB_RESOURCES_BY_TIER: dict[str, dict[str, dict[str, str]]] = {
    "compact": {"requests": {"cpu": "500m", "memory": "512Mi"}, "limits": {"cpu": "4", "memory": "4Gi"}},
    "standard": {"requests": {"cpu": "500m", "memory": "1Gi"}, "limits": {"cpu": "4", "memory": "4Gi"}},
    "large": {"requests": {"cpu": "1", "memory": "4Gi"}, "limits": {"cpu": "4", "memory": "8Gi"}},
}

PROFILE_JOB_RESOURCES_BY_WORKER_CLASS: dict[str, dict[str, dict[str, str]]] = {
    f"process.{profile.worker_class}": PROFILE_JOB_RESOURCES_BY_TIER[profile.k8s_resource_tier]
    for profile in PROFILE_IMPORTERS
    if profile.k8s_resource_tier is not None
}

SOURCE_PROFILE_IMPORTERS_BY_MODULE: dict[str, str] = {
    profile.module: profile.slug for profile in PROFILE_IMPORTERS if profile.slug != "florida-mqa-profile"
} | {"process.florida_mqa_profile": "florida-mqa-profile"}

PROFILE_SOURCES: dict[str, dict[str, str]] = {
    "cms-doctors": {"source_key": "cms-doctors", "display_name": "CMS Doctors & Clinicians"},
    "cms-order-referring": {"source_key": "cms-order-referring", "display_name": "CMS Order & Referring"},
    "cms-open-payments-trials": {
        "source_key": "cms-open-payments-trials",
        "display_name": "CMS Open Payments Clinical Trials",
    },
    **{
        profile.slug: {"source_key": profile.source_key, "display_name": profile.display_name}
        for profile in PROFILE_IMPORTERS
        if profile.slug not in {"cms-order-referring", "cms-open-payments-trials"}
    },
}

STATE_PROFILE_JOB_ADAPTERS: dict[str, dict[str, Any]] = {
    profile.slug: {
        "queue": f"arq:{profile.worker_class}",
        "function": "control_single_job_start",
        "payload": profile.payload,
        "target_module": profile.module,
        "target_function": profile.target_function,
    }
    for profile in PROFILE_IMPORTERS
}

STATE_PROFILE_CANCELABLE_IMPORTERS: frozenset[str] = frozenset(
    profile.slug for profile in PROFILE_IMPORTERS if profile.cancelable
)

STATE_PROFILE_PROVIDER_IMPORTERS: frozenset[str] = frozenset(STATE_PROFILE_JOB_ADAPTERS)


def _ptg_tier_worker(class_name: str, env_token: str, default_jobs: int) -> WorkerDef:
    return WorkerDef(
        class_name=class_name,
        queue_name=f"arq:{class_name}",
        importers=("ptg",),
        functions=(_PTG_CONTROL,),
        on_startup=_DB_STARTUP,
        max_jobs=default_jobs,
        max_jobs_env=f"HLTHPRT_MAX_PTG_{env_token}_JOBS",
        max_jobs_min=1,
        queue_read_limit=None,
        queue_read_limit_env=f"HLTHPRT_PTG_{env_token}_QUEUE_READ_LIMIT",
        queue_read_limit_multiplier=4,
        queue_read_limit_min=16,
        job_timeout=172800,
        job_timeout_env=f"HLTHPRT_PTG_{env_token}_JOB_TIMEOUT",
        job_timeout_fallback_env="HLTHPRT_PTG_JOB_TIMEOUT",
        job_timeout_min=1,
        burst=True,
    )


def _profile_worker(profile: ProfileImporterDef) -> WorkerDef:
    has_env_timeout = profile.job_timeout_env is not None
    return WorkerDef(
        class_name=profile.worker_class,
        queue_name=f"arq:{profile.worker_class}",
        importers=(profile.slug,),
        functions=(_CONTROL_SINGLE,),
        on_startup=_DB_STARTUP,
        max_jobs=1,
        queue_read_limit=1,
        job_timeout=0 if has_env_timeout else 24 * 60 * 60,
        job_timeout_env=profile.job_timeout_env,
        job_timeout_offset=profile.job_timeout_offset,
        job_timeout_min=24 * 60 * 60 if has_env_timeout else None,
    )


def _simple_single_worker(
    class_name: str,
    importer: str,
    *,
    job_timeout: int,
    max_tries: int | None = None,
) -> WorkerDef:
    return WorkerDef(
        class_name=class_name,
        queue_name=f"arq:{class_name}",
        importers=(importer,),
        functions=(_CONTROL_SINGLE,),
        on_startup=_DB_STARTUP,
        max_jobs=1,
        queue_read_limit=2 if max_tries is None else 1,
        job_timeout=job_timeout,
        burst=True,
        max_tries=max_tries,
    )


def _lifecycle_worker(
    class_name: str,
    importer: str,
    module: str,
    *,
    max_jobs: int = 4,
    queue_read_limit: int = 8,
    job_timeout: int = 86400,
    process_arq_name: str | None = None,
) -> WorkerDef:
    return WorkerDef(
        class_name=class_name,
        queue_name=f"arq:{class_name}",
        importers=(importer,),
        functions=(WorkerFuncRef(module, "process_data", arq_name=process_arq_name), _CONTROL_SINGLE),
        on_startup=(module, "startup"),
        on_shutdown=(module, "shutdown"),
        max_jobs=max_jobs,
        queue_read_limit=queue_read_limit,
        job_timeout=job_timeout,
    )


def _shutdown_finish_worker(
    class_name: str,
    module: str,
    *,
    max_jobs: int = 4,
    queue_read_limit: int = 8,
    job_timeout: int = 3600,
) -> WorkerDef:
    return WorkerDef(
        class_name=class_name,
        queue_name=f"arq:{class_name}",
        importers=(),
        role="finish",
        include_in_control=False,
        functions=(WorkerFuncRef(module, "shutdown"),),
        on_startup=_DB_STARTUP,
        max_jobs=max_jobs,
        queue_read_limit=queue_read_limit,
        job_timeout=job_timeout,
        burst=True,
    )


WORKER_DEFS: tuple[WorkerDef, ...] = (
    WorkerDef(
        class_name="RegistryFHIRCatalogSync",
        queue_name="arq:RegistryFHIRCatalogSync",
        importers=("registry-fhir-catalog-sync",),
        functions=(_CONTROL_SINGLE,),
        on_startup=("process.registry_fhir_catalog_worker", "fhir_catalog_sync_startup"),
        on_shutdown=("process.registry_fhir_catalog_worker", "fhir_catalog_sync_shutdown"),
        max_jobs=1,
        queue_read_limit=1,
        job_timeout=None,
        max_tries=1,
        burst=True,
    ),
    _simple_single_worker("RegistrySourceCheck", "registry-source-check", job_timeout=600, max_tries=1),
    _simple_single_worker("RegistryACASource", "registry-aca-source-worker", job_timeout=4200, max_tries=1),
    _simple_single_worker("RegistryPTGSource", "registry-ptg-source-worker", job_timeout=4200, max_tries=1),
    _simple_single_worker("RegistryCMSSource", "registry-cms-source-worker", job_timeout=4200, max_tries=1),
    WorkerDef(
        class_name="PTG",
        queue_name="arq:PTG",
        importers=("ptg",),
        functions=(_PTG_CONTROL,),
        on_startup=_DB_STARTUP,
        max_jobs=1,
        queue_read_limit=None,
        queue_read_limit_env="HLTHPRT_PTG_QUEUE_READ_LIMIT",
        queue_read_limit_multiplier=4,
        queue_read_limit_min=16,
        queue_read_limit_strict_env=True,
        job_timeout=172800,
        job_timeout_env="HLTHPRT_PTG_JOB_TIMEOUT",
        job_timeout_min=1,
        burst=True,
    ),
    _ptg_tier_worker("PTGSmall", "SMALL", 16),
    _ptg_tier_worker("PTGNormal", "NORMAL", 8),
    _ptg_tier_worker("PTGLarge", "LARGE", 3),
    _ptg_tier_worker("PTGHuge", "HUGE", 1),
    WorkerDef(
        class_name="PTGCandidateAudit",
        queue_name="arq:PTGCandidateAudit",
        importers=(
            "registry-publication-worker",
            "ptg-candidate-audit",
            "plan-pricing-projection",
            "plan-pricing-prewarm",
            "plan-pricing-em-distance",
            "ptg-provider-membership-projection",
            "plan-pricing-code-projection",
            "plan-pricing-em-attribution",
        ),
        functions=(_CONTROL_SINGLE,),
        on_startup=("process", "_ptg_candidate_audit_startup"),
        max_jobs=1,
        max_jobs_env="HLTHPRT_MAX_PTG_CANDIDATE_AUDIT_JOBS",
        max_jobs_min=1,
        queue_read_limit=None,
        queue_read_limit_env="HLTHPRT_PTG_CANDIDATE_AUDIT_QUEUE_READ_LIMIT",
        queue_read_limit_multiplier=1,
        queue_read_limit_min=1,
        job_timeout=172800,
        job_timeout_env="HLTHPRT_PTG_CANDIDATE_AUDIT_JOB_TIMEOUT",
        burst=True,
    ),
    WorkerDef(
        class_name="MRF",
        queue_name="arq:MRF",
        importers=("mrf",),
        functions=(
            WorkerFuncRef("process.mrf_initial_control", "init_file"),
            WorkerFuncRef("process.initial", "save_mrf_data"),
            WorkerFuncRef("process.initial", "process_plan"),
            WorkerFuncRef("process.initial", "process_json_index"),
            WorkerFuncRef("process.initial", "process_provider"),
            WorkerFuncRef("process.initial", "process_formulary"),
        ),
        on_startup=("process.initial", "startup"),
        on_shutdown=("process.initial", "mrf_worker_shutdown"),
        max_jobs=20,
        max_jobs_env="HLTHPRT_MAX_MRF_JOBS",
        max_jobs_strict_env=True,
        queue_read_limit=None,
        queue_read_limit_env="HLTHPRT_MRF_QUEUE_READ_LIMIT",
        queue_read_limit_multiplier=2,
        queue_read_limit_strict_env=True,
        job_timeout=7200,
        job_timeout_env="HLTHPRT_MRF_JOB_TIMEOUT",
        job_timeout_strict_env=True,
        burst=True,
    ),
    WorkerDef(
        class_name="MRF_start",
        queue_name="arq:MRF_start",
        importers=(),
        include_in_control=False,
        functions=(WorkerFuncRef("process.mrf_initial_control", "init_file"),),
        on_startup=("process.initial", "startup"),
        max_jobs=20,
        queue_read_limit=10,
        job_timeout=3600,
        burst=True,
    ),
    WorkerDef(
        class_name="NPI",
        queue_name="arq:NPI",
        importers=("npi",),
        functions=(_CONTROL_SINGLE,),
        on_startup=("process.npi", "startup"),
        on_shutdown=("process.npi", "shutdown"),
        max_jobs=1,
        max_jobs_env="HLTHPRT_MAX_NPI_JOBS",
        max_jobs_strict_env=True,
        queue_read_limit=None,
        queue_read_limit_env="HLTHPRT_NPI_QUEUE_READ_LIMIT",
        queue_read_limit_multiplier=2,
        queue_read_limit_strict_env=True,
        job_timeout=86400,
        job_timeout_env="HLTHPRT_NPI_JOB_TIMEOUT",
        job_timeout_min=1,
    ),
    _lifecycle_worker("NUCC", "nucc", "process.nucc", max_jobs=20, queue_read_limit=5),
    _simple_single_worker("CodeSets", "code-sets", job_timeout=3600),
    _simple_single_worker("MSDRG", "ms-drg", job_timeout=86400),
    _simple_single_worker("ClinicalReference", "clinical-reference", job_timeout=86400),
    _simple_single_worker("TerminologySynonyms", "terminology-synonyms", job_timeout=3600),
    _simple_single_worker("Geo", "geo", job_timeout=3600),
    _simple_single_worker("GeoCensus", "geo-census", job_timeout=3600),
    WorkerDef(
        class_name="Attributes",
        queue_name="arq:Attributes",
        importers=("plan-attributes",),
        functions=(
            WorkerFuncRef("process.attributes", "process_attributes"),
            WorkerFuncRef("process.attributes", "process_state_attributes"),
            WorkerFuncRef("process.attributes", "process_prices"),
            WorkerFuncRef("process.attributes", "process_benefits"),
            WorkerFuncRef("process.attributes", "save_attributes"),
            _CONTROL_SINGLE,
            WorkerFuncRef("process.attributes", "plan_attributes_control_start"),
        ),
        on_startup=("process.attributes", "startup"),
        on_shutdown=("process.attributes", "shutdown"),
        max_jobs=20,
        queue_read_limit=5,
        job_timeout=3600,
    ),
    _lifecycle_worker(
        "MRFSourceDiscovery", "mrf-source-discovery", "process.mrf_source_discovery", max_jobs=1, queue_read_limit=2
    ),
    WorkerDef(
        class_name="HospitalPrices",
        queue_name="arq:HospitalPrices",
        importers=("hospital-prices",),
        functions=(
            WorkerFuncRef("process.hospital_prices", "process_data"),
            WorkerFuncRef(
                "process",
                "_hospital_price_control_single_job_start",
                arq_name="control_single_job_start",
                max_tries=1,
            ),
        ),
        on_startup=_DB_STARTUP,
        max_jobs=1,
        queue_read_limit=2,
        job_timeout=604800,
    ),
    WorkerDef(
        class_name="ClaimsPricing",
        queue_name="arq:ClaimsPricing",
        importers=("claims-pricing", "claims-procedures"),
        functions=(
            WorkerFuncRef("process.claims_pricing", "claims_pricing_start"),
            WorkerFuncRef("process.claims_pricing", "claims_pricing_process_chunk"),
        ),
        on_startup=_DB_STARTUP,
        max_jobs=20,
        queue_read_limit=40,
        job_timeout=86400,
    ),
    WorkerDef(
        class_name="ClaimsProcedures",
        queue_name="arq:ClaimsPricing",
        importers=(),
        include_in_control=False,
        base_class_name="ClaimsPricing",
    ),
    WorkerDef(
        class_name="DrugClaims",
        queue_name="arq:DrugClaims",
        importers=("drug-claims",),
        functions=(
            WorkerFuncRef("process.drug_claims", "drug_claims_start"),
            WorkerFuncRef("process.drug_claims", "drug_claims_process_chunk"),
        ),
        on_startup=_DB_STARTUP,
        max_jobs=20,
        queue_read_limit=40,
        job_timeout=86400,
    ),
    WorkerDef(
        class_name="ProviderQuality",
        queue_name="arq:ProviderQuality",
        importers=("provider-quality",),
        functions=(
            WorkerFuncRef("process.provider_quality", "provider_quality_start"),
            WorkerFuncRef("process.provider_quality", "provider_quality_process_chunk"),
            WorkerFuncRef("process.provider_quality", "provider_quality_materialize_lsh_shard"),
            WorkerFuncRef("process.provider_quality", "provider_quality_materialize_measure_shard"),
            WorkerFuncRef("process.provider_quality", "provider_quality_materialize_domain_shard"),
            WorkerFuncRef("process.provider_quality", "provider_quality_materialize_score_shard"),
        ),
        on_startup=_DB_STARTUP,
        max_jobs=8,
        max_jobs_env="HLTHPRT_PROVIDER_QUALITY_SHARD_PARALLELISM",
        max_jobs_strict_env=True,
        queue_read_limit=None,
        queue_read_limit_multiplier=2,
        job_timeout=86400,
        max_tries=20,
    ),
    WorkerDef(
        class_name="ProviderEnrichment",
        queue_name="arq:ProviderEnrichment",
        importers=("provider-enrichment",),
        functions=(
            WorkerFuncRef("process.provider_enrichment", "process_data"),
            WorkerFuncRef("process.provider_enrichment", "save_provider_enrichment_data"),
            _CONTROL_SINGLE,
        ),
        on_startup=("process.provider_enrichment", "startup"),
        on_shutdown=("process.provider_enrichment", "shutdown"),
        max_jobs=20,
        queue_read_limit=40,
        job_timeout=86400,
    ),
    WorkerDef(
        class_name="ProviderDirectoryFHIR",
        queue_name="arq:ProviderDirectoryFHIR",
        importers=("provider-directory-fhir",),
        functions=(WorkerFuncRef("process.provider_directory_fhir", "process_data"), _CONTROL_SINGLE),
        on_startup=("process.provider_directory_fhir", "startup"),
        on_shutdown=("process.provider_directory_fhir", "shutdown"),
        max_jobs=2,
        queue_read_limit=4,
        job_timeout=PROVIDER_DIRECTORY_MIN_JOB_TIMEOUT_SECONDS,
        job_timeout_env="HLTHPRT_PROVIDER_DIRECTORY_FHIR_JOB_TIMEOUT",
        job_timeout_min=PROVIDER_DIRECTORY_MIN_JOB_TIMEOUT_SECONDS,
    ),
    *(_profile_worker(profile) for profile in PROFILE_IMPORTERS),
    WorkerDef(
        class_name="PartDFormularyNetwork",
        queue_name="arq:PartDFormularyNetwork",
        importers=("partd-formulary-network",),
        functions=(
            WorkerFuncRef("process.partd_formulary_network", "partd_formulary_network_start"),
            WorkerFuncRef("process.partd_formulary_network", "partd_formulary_network_process_chunk"),
        ),
        on_startup=_DB_STARTUP,
        max_jobs=4,
        max_jobs_env="HLTHPRT_MAX_PARTD_JOBS",
        max_jobs_strict_env=True,
        queue_read_limit=None,
        queue_read_limit_multiplier=2,
        job_timeout=86400,
    ),
    WorkerDef(
        class_name="PharmacyLicense",
        queue_name="arq:PharmacyLicense",
        importers=("pharmacy-license",),
        functions=(WorkerFuncRef("process.pharmacy_license", "pharmacy_license_start"),),
        on_startup=_DB_STARTUP,
        max_jobs=4,
        queue_read_limit=8,
        job_timeout=86400,
    ),
    _lifecycle_worker("PlacesZcta", "places-zcta", "process.places_zcta"),
    _lifecycle_worker("LODES", "lodes", "process.lodes"),
    _lifecycle_worker("MedicareEnrollment", "medicare-enrollment", "process.medicare_enrollment"),
    _lifecycle_worker("CMSDoctors", "cms-doctors", "process.cms_doctors"),
    _lifecycle_worker(
        "CMSNPD", "cms-npd", "process.cms_npd_typed_worker", max_jobs=1, queue_read_limit=1, job_timeout=21600
    ),
    _lifecycle_worker(
        "FacilityAnchors", "facility-anchors", "process.facility_anchors", max_jobs=1, queue_read_limit=2
    ),
    _lifecycle_worker(
        "CMSStarRatings",
        "cms-star-ratings",
        "process.cms_star_ratings",
        max_jobs=1,
        queue_read_limit=2,
        process_arq_name="process_data",
    ),
    _lifecycle_worker("PharmacyEconomics", "pharmacy-economics", "process.pharmacy_economics"),
    _lifecycle_worker(
        "EntityAddressUnified",
        "entity-address-unified",
        "process.entity_address_unified",
        max_jobs=1,
        queue_read_limit=16,
    ),
    WorkerDef(
        class_name="AddressArchive",
        queue_name="arq:AddressArchive",
        importers=(
            "address-archive-v2-migrate",
            "address-formatted-address",
            "address-numeric-grid-alias",
            "address-numeric-grid-alias-revoke",
            "address-strict-source-backfill",
        ),
        functions=(
            WorkerFuncRef("process.address_archive_migration", "process_data"),
            WorkerFuncRef("process.address_numeric_grid_alias_worker", "process_data"),
            WorkerFuncRef("process.address_numeric_grid_alias_worker", "process_address_numeric_grid_alias_revoke"),
            WorkerFuncRef("process.address_numeric_grid_alias_worker", "process_address_strict_source_backfill"),
            WorkerFuncRef("process.address_formatted_address", "process_address_formatted_address"),
            _CONTROL_SINGLE,
        ),
        on_startup=_DB_STARTUP,
        max_jobs=1,
        queue_read_limit=2,
        job_timeout=86400,
    ),
    _lifecycle_worker(
        "OpenAddresses",
        "openaddresses",
        "process.openaddresses",
        max_jobs=1,
        queue_read_limit=2,
        process_arq_name="process_data",
    ),
    WorkerDef(
        class_name="CustomNetworkCSV",
        queue_name="arq:CustomNetworkCSV",
        importers=("custom-network-csv",),
        functions=(
            WorkerFuncRef("process.custom_network_csv_worker", "run_custom_network_csv_job"),
            _CONTROL_SINGLE,
        ),
        on_startup=_DB_STARTUP,
        max_jobs=4,
        queue_read_limit=8,
        job_timeout=1800,
        burst=True,
    ),
    # Finish workers
    WorkerDef(
        class_name="SourceProfile_finish",
        queue_name="arq:SourceProfile_finish",
        importers=tuple(SOURCE_PROFILE_IMPORTERS_BY_MODULE.values()),
        role="finish",
        functions=(WorkerFuncRef("process.provider_profile_source_completion", "source_profile_finish"),),
        on_startup=("process.provider_profile_source_completion", "source_profile_finish_startup"),
        max_jobs=1,
        queue_read_limit=1,
        job_timeout=300,
    ),
    WorkerDef(
        class_name="MRF_finish",
        queue_name="arq:MRF_finish",
        importers=("mrf",),
        role="finish",
        functions=(WorkerFuncRef("process.initial", "shutdown", arq_name="shutdown"),),
        on_startup=_DB_STARTUP,
        max_jobs=1,
        max_jobs_env="HLTHPRT_MAX_MRF_FINISH_JOBS",
        max_jobs_strict_env=True,
        queue_read_limit=None,
        queue_read_limit_multiplier=1,
        job_timeout=43200,
        burst=True,
    ),
    WorkerDef(
        class_name="ClaimsPricing_finish",
        queue_name="arq:ClaimsPricing_finish",
        importers=("claims-pricing", "claims-procedures"),
        role="finish",
        functions=(WorkerFuncRef("process.claims_pricing", "claims_pricing_finalize"),),
        on_startup=_DB_STARTUP,
        max_jobs=5,
        queue_read_limit=10,
        job_timeout=86400,
        max_tries=720,
        burst=True,
    ),
    WorkerDef(
        class_name="ClaimsProcedures_finish",
        queue_name="arq:ClaimsPricing_finish",
        importers=(),
        role="finish",
        include_in_control=False,
        base_class_name="ClaimsPricing_finish",
    ),
    WorkerDef(
        class_name="DrugClaims_finish",
        queue_name="arq:DrugClaims_finish",
        importers=("drug-claims",),
        role="finish",
        functions=(WorkerFuncRef("process.drug_claims", "drug_claims_finalize"),),
        on_startup=_DB_STARTUP,
        max_jobs=5,
        queue_read_limit=10,
        job_timeout=86400,
        max_tries=720,
        burst=True,
    ),
    WorkerDef(
        class_name="ProviderQuality_finish",
        queue_name="arq:ProviderQuality_finish",
        importers=("provider-quality",),
        role="finish",
        functions=(
            WorkerFuncRef("process.provider_quality", "provider_quality_finalize"),
            WorkerFuncRef("process.provider_quality", "provider_quality_materialize_lsh_shard"),
            WorkerFuncRef("process.provider_quality", "provider_quality_materialize_measure_shard"),
            WorkerFuncRef("process.provider_quality", "provider_quality_materialize_domain_shard"),
            WorkerFuncRef("process.provider_quality", "provider_quality_materialize_score_shard"),
        ),
        on_startup=_DB_STARTUP,
        max_jobs=5,
        max_jobs_env="HLTHPRT_MAX_PROVIDER_QUALITY_FINISH_JOBS",
        max_jobs_strict_env=True,
        queue_read_limit=None,
        queue_read_limit_multiplier=2,
        job_timeout=86400,
        max_tries=720,
        burst=True,
    ),
    WorkerDef(
        class_name="PartDFormularyNetwork_finish",
        queue_name="arq:PartDFormularyNetwork_finish",
        importers=("partd-formulary-network",),
        role="finish",
        functions=(WorkerFuncRef("process.partd_formulary_network", "partd_formulary_network_finalize"),),
        on_startup=_DB_STARTUP,
        max_jobs=4,
        max_jobs_env="HLTHPRT_MAX_PARTD_FINISH_JOBS",
        max_jobs_strict_env=True,
        queue_read_limit=None,
        queue_read_limit_multiplier=2,
        job_timeout=3600,
        burst=True,
    ),
    WorkerDef(
        class_name="PharmacyLicense_finish",
        queue_name="arq:PharmacyLicense_finish",
        importers=("pharmacy-license",),
        role="finish",
        functions=(WorkerFuncRef("process.pharmacy_license", "pharmacy_license_finalize"),),
        on_startup=_DB_STARTUP,
        max_jobs=4,
        queue_read_limit=8,
        job_timeout=3600,
        burst=True,
    ),
    _shutdown_finish_worker(
        "ProviderEnrichment_finish", "process.provider_enrichment", max_jobs=5, queue_read_limit=10, job_timeout=86400
    ),
    _shutdown_finish_worker("PlacesZcta_finish", "process.places_zcta"),
    _shutdown_finish_worker("LODES_finish", "process.lodes"),
    _shutdown_finish_worker("MedicareEnrollment_finish", "process.medicare_enrollment"),
    _shutdown_finish_worker("CMSDoctors_finish", "process.cms_doctors"),
    _shutdown_finish_worker("FacilityAnchors_finish", "process.facility_anchors"),
    _shutdown_finish_worker("PharmacyEconomics_finish", "process.pharmacy_economics"),
    _shutdown_finish_worker(
        "EntityAddressUnified_finish", "process.entity_address_unified", max_jobs=1, queue_read_limit=2
    ),
)

WORKER_DEFS_BY_NAME: dict[str, WorkerDef] = {worker.class_name: worker for worker in WORKER_DEFS}

PTG_CONTROL_QUEUE_BY_RESOURCE_CLASS: dict[str, str] = {
    "legacy": WORKER_DEFS_BY_NAME["PTG"].queue_name,
    "small": WORKER_DEFS_BY_NAME["PTGSmall"].queue_name,
    "normal": WORKER_DEFS_BY_NAME["PTGNormal"].queue_name,
    "large": WORKER_DEFS_BY_NAME["PTGLarge"].queue_name,
    "huge": WORKER_DEFS_BY_NAME["PTGHuge"].queue_name,
}

_CLI_MOD = "process.registry.cli_commands"

START_CLI_COMMANDS: dict[str, tuple[str, str]] = {
    "mrf": (_CLI_MOD, "mrf"),
    "plan-attributes": (_CLI_MOD, "plan_attributes"),
    "npi": (_CLI_MOD, "npi"),
    "ptg": (_CLI_MOD, "ptg"),
    "ptg-candidate-audit": (_CLI_MOD, "ptg_candidate_audit"),
    "claims-pricing": (_CLI_MOD, "claims_pricing"),
    "claims-procedures": (_CLI_MOD, "claims_procedures"),
    "drug-claims": (_CLI_MOD, "drug_claims"),
    "provider-quality": (_CLI_MOD, "provider_quality"),
    "provider-directory-fhir": (_CLI_MOD, "provider_directory_fhir"),
    "provider-directory-admission-backfill": (_CLI_MOD, "provider_directory_admission_backfill"),
    "provider-directory-selection-receipt-backfill": (_CLI_MOD, "provider_directory_selection_receipt_backfill"),
    "partd-formulary-network": (_CLI_MOD, "partd_formulary_network"),
    "pharmacy-license": (_CLI_MOD, "pharmacy_license"),
    **{profile.slug: (profile.module, profile.cli_attr) for profile in PROFILE_IMPORTERS},
    "places-zcta": (_CLI_MOD, "places_zcta"),
    "provider-enrichment": (_CLI_MOD, "provider_enrichment"),
    "lodes": (_CLI_MOD, "lodes"),
    "medicare-enrollment": (_CLI_MOD, "medicare_enrollment"),
    "mrf-source-discovery": (_CLI_MOD, "mrf_source_discovery_command"),
    "hospital-prices": (_CLI_MOD, "hospital_prices"),
    "cms-doctors": (_CLI_MOD, "cms_doctors"),
    "cms-npd": (_CLI_MOD, "cms_npd"),
    "facility-anchors": (_CLI_MOD, "facility_anchors"),
    "cms-star-ratings": (_CLI_MOD, "cms_star_ratings_command"),
    "cms-star-ratings-relink": (_CLI_MOD, "cms_star_ratings_relink_command"),
    "pharmacy-economics": (_CLI_MOD, "pharmacy_economics"),
    "entity-address-unified": (_CLI_MOD, "entity_address_unified"),
    "openaddresses": (_CLI_MOD, "openaddresses"),
    "address-archive-v2-migrate": (_CLI_MOD, "address_archive_v2_migrate"),
    "address-formatted-address": (_CLI_MOD, "address_formatted_address"),
    "address-numeric-grid-alias": (_CLI_MOD, "address_numeric_grid_alias"),
    "address-strict-source-backfill": (_CLI_MOD, "address_strict_source_backfill"),
    "address-numeric-grid-alias-revoke": (_CLI_MOD, "address_numeric_grid_alias_revoke"),
    "geo": ("process.geo_import", "geo_lookup"),
    "geo-census": ("process.geo_census_import", "geo_census_lookup"),
    "nucc": (_CLI_MOD, "nucc"),
    "code-sets": (_CLI_MOD, "code_sets"),
    "ms-drg": (_CLI_MOD, "ms_drg"),
    "clinical-reference": (_CLI_MOD, "clinical_reference"),
    "terminology-synonyms": (_CLI_MOD, "terminology_synonyms"),
    "registry-publication-worker": ("process.registry_publication_worker", "registry_publication_worker_command"),
    "registry-ptg-source-worker": ("process.registry_ptg_source_worker", "registry_ptg_source_worker_command"),
    "registry-cms-source-worker": ("process.registry_cms_source_worker", "registry_cms_source_worker_command"),
    "registry-source-check": ("process.registry_source_check", "registry_source_check_command"),
    "registry-fhir-catalog-sync": ("process.registry_fhir_catalog_worker", "registry_fhir_catalog_sync_command"),
    "registry-aca-source-worker": ("process.registry_aca_source_worker", "registry_aca_source_worker_command"),
}

FINISH_CLI_COMMANDS: dict[str, tuple[str, str]] = {
    "mrf": (_CLI_MOD, "mrf_end"),
    "claims-pricing": (_CLI_MOD, "claims_pricing_end"),
    "claims-procedures": (_CLI_MOD, "claims_pricing_end"),
    "drug-claims": (_CLI_MOD, "drug_claims_end"),
    "provider-quality": (_CLI_MOD, "provider_quality_end"),
    "partd-formulary-network": (_CLI_MOD, "partd_formulary_network_end"),
    "pharmacy-license": (_CLI_MOD, "pharmacy_license_end"),
}

FINISH_IMPORTERS: frozenset[str] = frozenset(FINISH_CLI_COMMANDS)

CLI_COMMAND_ALIASES: dict[str, tuple[str, str]] = {
    attr_name: (module_name, attr_name)
    for module_name, attr_name in (*START_CLI_COMMANDS.values(), *FINISH_CLI_COMMANDS.values())
}

LAZY_SYMBOL_ALIASES: dict[str, tuple[str, str]] = {
    "db_startup": ("process.ext.utils", "db_startup"),
    "initiate_address_archive_migration": ("process.address_archive_migration", "main"),
    "initiate_address_numeric_grid_alias": ("process.address_numeric_grid_alias_worker", "main"),
    "initiate_claims_pricing": ("process.claims_pricing", "main"),
    "finish_claims_pricing": ("process.claims_pricing", "finish_main"),
    "initiate_clinical_reference": ("process.clinical_reference", "main"),
    "initiate_cms_doctors": ("process.cms_doctors", "main"),
    "initiate_cms_npd": ("process.cms_npd_typed_worker", "main"),
    "initiate_cms_star_ratings": ("process.cms_star_ratings", "main"),
    "refresh_hospital_price_care_compare_links": (
        "process.cms_care_compare_mapping",
        "refresh_hospital_price_care_compare_links",
    ),
    "initiate_code_sets": ("process.code_sets", "main"),
    "initiate_drug_claims": ("process.drug_claims", "main"),
    "finish_drug_claims": ("process.drug_claims", "finish_main"),
    "initiate_entity_address_unified": ("process.entity_address_unified", "main"),
    "initiate_facility_anchors": ("process.facility_anchors", "main"),
    "initiate_hospital_prices": ("process.hospital_prices", "main"),
    "initiate_lodes": ("process.lodes", "main"),
    "initiate_medicare_enrollment": ("process.medicare_enrollment", "main"),
    "initiate_mrf": ("process.initial", "main"),
    "finish_mrf": ("process.initial", "finish_main"),
    "initiate_mrf_source_discovery": ("process.mrf_source_discovery", "main"),
    "initiate_ms_drg": ("process.ms_drg", "main"),
    "initiate_npi": ("process.npi", "main"),
    "initiate_nucc": ("process.nucc", "main"),
    "initiate_openaddresses": ("process.openaddresses", "main"),
    "process_openaddresses_data": ("process.openaddresses", "process_data"),
    "initiate_partd_formulary_network": ("process.partd_formulary_network", "main"),
    "finish_partd_formulary_network": ("process.partd_formulary_network", "finish_main"),
    "initiate_pharmacy_economics": ("process.pharmacy_economics", "main"),
    "initiate_pharmacy_license": ("process.pharmacy_license", "main"),
    "finish_pharmacy_license": ("process.pharmacy_license", "finish_main"),
    "initiate_places_zcta": ("process.places_zcta", "main"),
    "initiate_plan_attributes": ("process.attributes", "main"),
    "initiate_provider_directory_fhir": ("process.provider_directory_fhir", "main"),
    "backfill_provider_directory_admission_seal": (
        "process.provider_directory_admission_seal",
        "backfill_provider_directory_admission_seal",
    ),
    "backfill_provider_directory_selection_receipt": (
        "process.provider_directory_selection_receipt_backfill",
        "backfill_provider_directory_selection_receipt",
    ),
    "initiate_provider_enrichment": ("process.provider_enrichment", "main"),
    "initiate_provider_quality": ("process.provider_quality", "main"),
    "finish_provider_quality": ("process.provider_quality", "finish_main"),
    "initiate_ptg": ("process.ptg", "main"),
    "initiate_ptg_candidate_audit": ("process.ptg_candidate_audit", "main"),
    "initiate_terminology_synonyms": ("process.terminology_synonyms", "main"),
    "run_address_alias_revoke_command": (
        "process.address_numeric_grid_alias_worker",
        "run_address_alias_revoke_command",
    ),
    "run_address_formatted_address_command": (
        "process.address_formatted_address",
        "run_address_formatted_address_command",
    ),
    "run_address_strict_source_backfill_command": (
        "process.address_numeric_grid_alias_worker",
        "run_address_strict_source_backfill_command",
    ),
}

STOP_COMMAND_DEFS: tuple[StopCommandDef, ...] = (
    StopCommandDef("mrf", "process.MRF", "process.MRF_finish", "Drain remaining MRF jobs and run the finish queue."),
    StopCommandDef(
        "claims-pricing",
        "process.ClaimsPricing",
        "process.ClaimsPricing_finish",
        "Drain claims pricing chunk jobs and run the finalize queue.",
    ),
    StopCommandDef(
        "claims-procedures",
        "process.ClaimsProcedures",
        "process.ClaimsProcedures_finish",
        "Drain procedures claims jobs and run the finalize queue.",
    ),
    StopCommandDef(
        "drug-claims",
        "process.DrugClaims",
        "process.DrugClaims_finish",
        "Drain drug claims jobs and run the finalize queue.",
    ),
    StopCommandDef(
        "provider-enrichment",
        "process.ProviderEnrichment",
        "process.ProviderEnrichment_finish",
        "Drain provider enrichment jobs and trigger NPI-style shutdown publish.",
    ),
    StopCommandDef(
        "partd-formulary-network",
        "process.PartDFormularyNetwork",
        "process.PartDFormularyNetwork_finish",
        "Drain Part D formulary jobs and run the finalize queue.",
    ),
    StopCommandDef(
        "pharmacy-license",
        "process.PharmacyLicense",
        "process.PharmacyLicense_finish",
        "Drain pharmacy-license jobs and run the finalize queue.",
    ),
)
