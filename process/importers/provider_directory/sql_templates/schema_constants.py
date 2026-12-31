# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Core schema, FHIR extension, artifact target, model, and US state FIPS tables."""

from __future__ import annotations

from pathlib import Path

from db.models import (
    ProviderDirectoryAPIEndpoint,
    ProviderDirectoryBulkAcquisitionCheckpoint,
    ProviderDirectoryBulkOutputCheckpoint,
    ProviderDirectoryCanonicalResource,
    ProviderDirectoryCapability,
    ProviderDirectoryDatasetAffiliationOrganization,
    ProviderDirectoryDatasetInsurancePlan,
    ProviderDirectoryDatasetNetworkPlan,
    ProviderDirectoryDatasetRehydrationCheckpoint,
    ProviderDirectoryDatasetResource,
    ProviderDirectoryEndpoint,
    ProviderDirectoryEndpointDataset,
    ProviderDirectoryHealthcareService,
    ProviderDirectoryInsurancePlan,
    ProviderDirectoryLocation,
    ProviderDirectoryOrganization,
    ProviderDirectoryOrganizationAffiliation,
    ProviderDirectoryPaginationCheckpoint,
    ProviderDirectoryPractitioner,
    ProviderDirectoryPractitionerRole,
    ProviderDirectoryProfileBuildCheckpoint,
    ProviderDirectoryReverseLookupCheckpoint,
    ProviderDirectorySource,
    ProviderDirectorySourceResource,
)
from process import provider_directory_source_selection as source_selection
from process.provider_directory_source_summary import SOURCE_SUMMARY_METADATA_KEY
from process.uhc_final_publication_contract import PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY

__all__ = (
    "CANONICAL_RESOURCE_MODELS",
    "FHIR_FETCH_MODES",
    "FHIR_ONBOARDING_GATEWAY_HOSTS",
    "LINKED_REFERENCE_FIELDS",
    "LINKED_RESOURCE_TYPES",
    "PLAN_NET_ACCEPTING_PATIENTS_CODES",
    "PLAN_NET_DELIVERY_METHOD_EXTENSION_URLS",
    "PLAN_NET_NETWORK_REFERENCE_EXTENSION_URLS",
    "PLAN_NET_NEW_PATIENTS_EXTENSION_URLS",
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
    "REVIEWED_ACCEPTING_MEDICAID_EXTENSION_URLS",
    "REVIEWED_TELEHEALTH_EXTENSION_URLS",
    "SEMANTIC_PROJECTION_AS_OF_METADATA_KEY",
    "SOURCE_MODELS",
    "US_STATE_ABBRS",
    "US_STATE_FIPS_TO_ABBR",
)

_REPO_ROOT = Path(__file__).resolve().parents[4]

PLAN_NET_NETWORK_REFERENCE_EXTENSION_URLS = frozenset(
    {
        ("http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference"),
        ("https://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference"),
        ("http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-ParticipatingNetwork-extension"),
    }
)
PLAN_NET_NEW_PATIENTS_EXTENSION_URLS = frozenset(
    url.lower()
    for url in {
        ("http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/newpatients"),
        ("https://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/newpatients"),
        ("http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-NewPatients-extension"),
        ("https://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-NewPatients-extension"),
    }
)
PLAN_NET_ACCEPTING_PATIENTS_CODES = frozenset(
    {
        "nopt",
        "newpt",
        "existptonly",
        "existptfam",
    }
)
PLAN_NET_DELIVERY_METHOD_EXTENSION_URLS = frozenset(
    url.lower()
    for url in {
        ("http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/delivery-method"),
        ("https://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/delivery-method"),
    }
)
REVIEWED_TELEHEALTH_EXTENSION_URLS = frozenset(
    {
        "https://healthporta.com/fhir/provider-directory/telehealth",
    }
)
REVIEWED_ACCEPTING_MEDICAID_EXTENSION_URLS = frozenset(
    {
        "https://healthporta.com/fhir/provider-directory/accepting-medicaid",
    }
)
FHIR_FETCH_MODES = (
    frozenset({"rest_bundle", "rest_read", "bulk_ndjson", "graphql"}) | source_selection.DIRECTORY_FETCH_MODES
)
LINKED_RESOURCE_TYPES = frozenset(
    {
        "InsurancePlan",
        "Practitioner",
        "Organization",
        "Location",
        "HealthcareService",
        "Endpoint",
    }
)
LINKED_REFERENCE_FIELDS = {
    "InsurancePlan": {
        "Organization": ("owned_by_ref", "administered_by_ref", "network_refs"),
        "Location": ("coverage_area_refs",),
    },
    "PractitionerRole": {
        "Practitioner": ("practitioner_ref",),
        "Organization": ("organization_ref", "network_refs"),
        "Location": ("location_refs",),
        "HealthcareService": ("healthcare_service_refs",),
        "InsurancePlan": ("insurance_plan_refs",),
        "Endpoint": ("endpoint_refs",),
    },
    "Organization": {
        "Endpoint": ("endpoint_refs",),
    },
    "HealthcareService": {
        "Location": ("location_refs",),
        "Endpoint": ("endpoint_refs",),
    },
    "OrganizationAffiliation": {
        "Organization": ("organization_ref", "participating_organization_ref", "network_refs"),
        "Location": ("location_refs",),
        "HealthcareService": ("healthcare_service_refs",),
        "Endpoint": ("endpoint_refs",),
    },
}
RESOURCE_ENDPOINT_FIELDS = {
    "InsurancePlan": "endpoint_insurance_plan",
    "Practitioner": "endpoint_practitioner",
    "Organization": "endpoint_organization",
    "Location": "endpoint_location",
    "PractitionerRole": "endpoint_practitioner_role",
    "HealthcareService": "endpoint_healthcare_service",
    "OrganizationAffiliation": "endpoint_organization_affiliation",
    "Endpoint": "endpoint_endpoint",
}
PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_METADATA_KEY = "dataset_network_plan"
PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_METADATA_KEY = "dataset_affiliation_organization"
PROVIDER_DIRECTORY_ADMISSION_MUTABLE_METADATA_KEYS = frozenset(
    {
        PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_METADATA_KEY,
        PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_METADATA_KEY,
        PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY,
        SOURCE_SUMMARY_METADATA_KEY,
    }
)
SEMANTIC_PROJECTION_AS_OF_METADATA_KEY = "semantic_projection_as_of"
PROVIDER_DIRECTORY_ADDRESS_CORROBORATION_INDEXES = (
    "pd_price_addr_corrob_lookup_idx",
    "pd_price_addr_corrob_active_lookup_idx",
    "pd_price_addr_corrob_source_snapshot_idx",
    "pd_price_addr_corrob_plan_pair_idx",
    "pd_price_addr_corrob_pd_source_idx",
    "pd_price_addr_corrob_network_names_gin",
)
PROVIDER_DIRECTORY_NETWORK_CATALOG_INDEX_SUFFIXES = (
    "source_network_idx",
    "source_idx",
    "network_key_idx",
    "issuer_network_key_idx",
    "name_idx",
)
PROVIDER_DIRECTORY_PUBLISH_ARTIFACT_TARGETS = (
    "dataset_network_plan",
    "dataset_affiliation_organization",
    "location_contacts",
    "location_coordinates",
    "resource_id_npis",
    "location_address_keys",
    "location_archive",
    "address_overlay",
    "profile",
    "network_catalog",
    "corroboration",
)
PROVIDER_DIRECTORY_PUBLISH_ARTIFACT_TARGET_ALIASES = {
    "all": PROVIDER_DIRECTORY_PUBLISH_ARTIFACT_TARGETS,
    "*": PROVIDER_DIRECTORY_PUBLISH_ARTIFACT_TARGETS,
    "addresses": (
        "location_contacts",
        "location_coordinates",
        "resource_id_npis",
        "location_address_keys",
        "location_archive",
        "address_overlay",
        "network_catalog",
        "corroboration",
    ),
    "address_artifacts": (
        "location_contacts",
        "location_coordinates",
        "location_address_keys",
        "location_archive",
        "address_overlay",
    ),
    "dataset_serving_relations": (
        "dataset_network_plan",
        "dataset_affiliation_organization",
    ),
    "location": (
        "location_contacts",
        "location_coordinates",
        "location_address_keys",
        "location_archive",
    ),
    "locations": (
        "location_contacts",
        "location_coordinates",
        "location_address_keys",
        "location_archive",
    ),
    "network": (
        "dataset_network_plan",
        "dataset_affiliation_organization",
        "network_catalog",
    ),
    "networks": (
        "dataset_network_plan",
        "dataset_affiliation_organization",
        "network_catalog",
    ),
    "profile_data": ("profile",),
    "profiles": ("profile",),
    "ptg_corroboration": ("corroboration",),
}
PROVIDER_DIRECTORY_ARTIFACT_TARGET_RESOURCE_ALTERNATIVES = {
    "dataset_network_plan": (frozenset({"InsurancePlan"}),),
    "dataset_affiliation_organization": (frozenset({"OrganizationAffiliation"}),),
    "location_contacts": (frozenset({"Location"}),),
    "location_coordinates": (frozenset({"Location"}),),
    "resource_id_npis": (
        frozenset({"Practitioner"}),
        frozenset({"Organization"}),
    ),
    "location_address_keys": (frozenset({"Location"}),),
    "location_archive": (
        frozenset({"Location"}),
        frozenset({"Organization"}),
    ),
    "address_overlay": (
        frozenset({"Location", "Practitioner", "PractitionerRole"}),
        frozenset({"Location", "Organization", "OrganizationAffiliation"}),
        frozenset({"Organization"}),
    ),
    "profile": (frozenset({"Practitioner"}),),
    "network_catalog": (
        frozenset({"InsurancePlan"}),
        frozenset({"PractitionerRole"}),
        frozenset({"OrganizationAffiliation"}),
    ),
    "corroboration": (
        frozenset({"InsurancePlan", "Location", "PractitionerRole"}),
        frozenset({"InsurancePlan", "Organization"}),
    ),
}
PROVIDER_DIRECTORY_ARTIFACT_TARGET_RESOURCE_TYPES = {
    "dataset_network_plan": frozenset({"InsurancePlan"}),
    "dataset_affiliation_organization": frozenset({"OrganizationAffiliation"}),
    "location_contacts": frozenset({"Location"}),
    "location_coordinates": frozenset({"Location"}),
    "resource_id_npis": frozenset({"Organization", "Practitioner"}),
    "location_address_keys": frozenset({"Location"}),
    "location_archive": frozenset({"Location", "Organization", "Practitioner"}),
    "address_overlay": frozenset(
        {
            "HealthcareService",
            "Location",
            "Organization",
            "OrganizationAffiliation",
            "Practitioner",
            "PractitionerRole",
        }
    ),
    "profile": frozenset(
        {
            "Endpoint",
            "HealthcareService",
            "Organization",
            "OrganizationAffiliation",
            "Practitioner",
            "PractitionerRole",
        }
    ),
    "network_catalog": frozenset(
        {
            "InsurancePlan",
            "Organization",
            "OrganizationAffiliation",
            "PractitionerRole",
        }
    ),
    "corroboration": frozenset(
        {
            "InsurancePlan",
            "Location",
            "Organization",
            "OrganizationAffiliation",
            "Practitioner",
            "PractitionerRole",
        }
    ),
}
PROVIDER_DIRECTORY_ARTIFACT_RESOURCE_TYPES = frozenset().union(
    *PROVIDER_DIRECTORY_ARTIFACT_TARGET_RESOURCE_TYPES.values()
)
PROVIDER_DIRECTORY_ARTIFACT_TARGET_PREREQUISITES = {
    "corroboration": ("address_overlay", "network_catalog"),
}
RESOURCE_MODELS_BY_TYPE = {
    "InsurancePlan": ProviderDirectoryInsurancePlan,
    "Practitioner": ProviderDirectoryPractitioner,
    "Organization": ProviderDirectoryOrganization,
    "Location": ProviderDirectoryLocation,
    "PractitionerRole": ProviderDirectoryPractitionerRole,
    "HealthcareService": ProviderDirectoryHealthcareService,
    "OrganizationAffiliation": ProviderDirectoryOrganizationAffiliation,
    "Endpoint": ProviderDirectoryEndpoint,
}
RESOURCE_MODELS = tuple(RESOURCE_MODELS_BY_TYPE.values())
RESOURCE_TYPES_BY_MODEL = {model: resource_type for resource_type, model in RESOURCE_MODELS_BY_TYPE.items()}
SOURCE_MODELS = (
    ProviderDirectoryAPIEndpoint,
    ProviderDirectorySource,
    ProviderDirectoryCapability,
    ProviderDirectoryInsurancePlan,
    ProviderDirectoryPractitioner,
    ProviderDirectoryOrganization,
    ProviderDirectoryLocation,
    ProviderDirectoryPractitionerRole,
    ProviderDirectoryHealthcareService,
    ProviderDirectoryOrganizationAffiliation,
    ProviderDirectoryEndpoint,
)
CANONICAL_RESOURCE_MODELS = (
    ProviderDirectoryEndpointDataset,
    ProviderDirectoryDatasetResource,
    ProviderDirectoryDatasetInsurancePlan,
    ProviderDirectoryDatasetNetworkPlan,
    ProviderDirectoryDatasetAffiliationOrganization,
    ProviderDirectoryCanonicalResource,
    ProviderDirectorySourceResource,
    ProviderDirectoryDatasetRehydrationCheckpoint,
    ProviderDirectoryBulkAcquisitionCheckpoint,
    ProviderDirectoryBulkOutputCheckpoint,
    ProviderDirectoryPaginationCheckpoint,
    ProviderDirectoryProfileBuildCheckpoint,
    ProviderDirectoryReverseLookupCheckpoint,
)
US_STATE_FIPS_TO_ABBR = {
    "01": "AL",
    "02": "AK",
    "04": "AZ",
    "05": "AR",
    "06": "CA",
    "08": "CO",
    "09": "CT",
    "10": "DE",
    "11": "DC",
    "12": "FL",
    "13": "GA",
    "15": "HI",
    "16": "ID",
    "17": "IL",
    "18": "IN",
    "19": "IA",
    "20": "KS",
    "21": "KY",
    "22": "LA",
    "23": "ME",
    "24": "MD",
    "25": "MA",
    "26": "MI",
    "27": "MN",
    "28": "MS",
    "29": "MO",
    "30": "MT",
    "31": "NE",
    "32": "NV",
    "33": "NH",
    "34": "NJ",
    "35": "NM",
    "36": "NY",
    "37": "NC",
    "38": "ND",
    "39": "OH",
    "40": "OK",
    "41": "OR",
    "42": "PA",
    "44": "RI",
    "45": "SC",
    "46": "SD",
    "47": "TN",
    "48": "TX",
    "49": "UT",
    "50": "VT",
    "51": "VA",
    "53": "WA",
    "54": "WV",
    "55": "WI",
    "56": "WY",
    "60": "AS",
    "66": "GU",
    "69": "MP",
    "72": "PR",
    "78": "VI",
}
US_STATE_ABBRS = tuple(US_STATE_FIPS_TO_ABBR[fips] for fips in sorted(US_STATE_FIPS_TO_ABBR))
FHIR_ONBOARDING_GATEWAY_HOSTS = {
    "apps.availity.com",
    "partners.centene.com",
}
PROVIDER_DIRECTORY_BLOCKER_REGISTRY_PATH = _REPO_ROOT / "specs/provider_directory_blocker_registry.json"
PROVIDER_DIRECTORY_ENDPOINT_ACQUISITION_MANIFEST_PATH = (
    _REPO_ROOT / "specs/provider_directory_endpoint_acquisition_manifest.json"
)
