# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Payer GraphQL queries, endpoint registries, expected resource maps, and pagination bases."""

from __future__ import annotations

from process import provider_directory_anthem as anthem
from process import provider_directory_christus as christus
from process import provider_directory_highmark as highmark
from process import provider_directory_humana as humana
from process import provider_directory_kaiser as kaiser
from process import provider_directory_molina as molina
from process import provider_directory_pacificsource as pacificsource
from process import provider_directory_selecthealth as selecthealth
from process import provider_directory_source_selection as source_selection
from process.importers.provider_directory.pagination import (
    DEFAULT_RESOURCES,
    IDAHO_MEDICAID_PROVIDER_DIRECTORY_BASE,
    NEBRASKA_DHHS_PROVIDER_DIRECTORY_BASE,
)
from process.provider_directory_source_coverage import MICHIGAN_PROVIDER_DIRECTORY_BASE

__all__ = (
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
    "CARESOURCE_PROVIDER_DIRECTORY_BASE",
    "CENTENE_PROVIDER_DIRECTORY_DOC_URL",
    "CIGNA_PROVIDER_DIRECTORY_BASE",
    "CONTRA_COSTA_PROVIDER_DIRECTORY_BASE",
    "DEVOTED_PROVIDER_DIRECTORY_BASE",
    "EL_DORADO_COUNTY_LEGACY_PROVIDER_DIRECTORY_BASE",
    "EL_DORADO_COUNTY_PROVIDER_DIRECTORY_BASE",
    "EL_DORADO_COUNTY_PROVIDER_DIRECTORY_DOCUMENT_URL",
    "EXPECTED_NONEMPTY_RESOURCES_BY_BASE",
    "FHIR_OFFSET_PAGINATION_BASES",
    "FHIR_SYNTHETIC_OFFSET_PAGINATION_BASES",
    "FHIR_SYNTHETIC_ROW_OFFSET_PAGINATION_BASES",
    "FHIR_SYNTHETIC_SKIP_PAGINATION_BASES",
    "FLORIDA_BLUE_PROVIDER_DIRECTORY_BASE",
    "HAP_PROVIDER_DIRECTORY_BASE",
    "HUMANA_PROVIDER_DIRECTORY_BASE",
    "IEHP_PROVIDER_DIRECTORY_BASE",
    "INDEPENDENCE_PROVIDER_DIRECTORY_BASE",
    "IOWA_MEDICAID_PROVIDER_DIRECTORY_BASE",
    "MAINE_PROVIDER_DIRECTORY_BASE",
    "MAINE_SUPPORTED_RESOURCES",
    "MISSOURI_PROVIDER_DIRECTORY_BASE",
    "MOLINA_PROVIDER_DIRECTORY_BASE",
    "NETSMART_PROVIDER_DIRECTORY_BASES",
    "PAGINATION_CHECKPOINT_API_BASES",
    "PENNSYLVANIA_MEDICAID_PROVIDER_DIRECTORY_BASE",
    "REST_PAGE_PREFETCH_DETERMINISTIC_API_BASES",
    "REVIEWED_PRACTITIONER_ROLE_PARTITION_RESOURCES",
    "SAN_BERNARDINO_COUNTY_PROVIDER_DIRECTORY_BASE",
    "SAN_MATEO_COUNTY_PROVIDER_DIRECTORY_BASE",
    "SCAN_EXPECTED_NONEMPTY_RESOURCES",
    "SCAN_LAST_UPDATED_PARTITION_RESOURCES",
    "SCAN_PRACTITIONER_ROLE_REVERSE_LOOKUP_PARAMS",
    "SIMPRA_PROVIDER_DIRECTORY_BASE",
    "STATE_EXPECTED_NONEMPTY_RESOURCES",
    "TMHP_PROVIDER_DIRECTORY_BASE",
    "UHC_PLAN_GRAPH_RESOURCE_TYPES",
    "UHC_PROVIDER_DIRECTORY_BASE",
    "UHC_SUPPORTED_RESOURCES",
    "WASHINGTON_PROVIDER_DIRECTORY_BASE",
    "WYOMING_PROVIDER_DIRECTORY_BASE",
)

ALOHR_PUBLIC_PROVIDER_DIRECTORY_BASE = "https://alohr.esante.us/public/providers"
ALOHR_FHIR_PROVIDER_DIRECTORY_BASE = "https://fhir.alabamaonehealthrecord.com/csp/healthshare/hsods/fhir/r4"
ALOHR_GRAPHQL_RESOURCE_TYPES = (
    "Location",
    "Organization",
    "Practitioner",
    "PractitionerRole",
)
ALOHR_PROVIDER_QUERY = """
query ALOHR_PROVIDER_FIND($criteria: ProviderSearchCriteria, $nextToken: String) {
  providers(criteria: $criteria, nextToken: $nextToken) {
    providers {
      providerId
      firstName
      lastName
      npi
      phone
      email
      specialty
      specialtyDescription
      telehealth
      acceptingMedicaid
      languages
      address { street1 street2 city state zip county }
      addresses { type street1 street2 city state zip county }
    }
    nextToken
  }
}
"""
ALOHR_ORGANIZATION_QUERY = """
query ALOHR_ORG_FIND($criteria: ProviderOrgSearchCriteria, $nextToken: String) {
  providerOrgs(criteria: $criteria, nextToken: $nextToken) {
    providerOrganizations {
      orgId
      name
      npi
      specialty
      specialtyDescription
      addresses { type street1 street2 city state zip county }
      contacts { contacts { system value use } }
    }
    nextToken
  }
}
"""
ALOHR_PROBE_QUERY = """
query ALOHR_HEALTH {
  providers(criteria: {}) { nextToken }
}
"""
AETNA_PROVIDER_DIRECTORY_DATA_BASE = "https://apif1.aetna.com/fhir/v1/providerdirectorydata"
CIGNA_PROVIDER_DIRECTORY_BASE = "https://fhir.cigna.com/ProviderDirectory/v1"
CARESOURCE_PROVIDER_DIRECTORY_BASE = (
    "https://orchestrateserver.caresource.careevolution.com/api/fhir/provider-directory"
)
CENTENE_PROVIDER_DIRECTORY_DOC_URL = (
    "https://external-api.my.centene.com/partner-portal/files?"
    "url=OASFiles/docs/FHIR-ProviderDirectory-GettingStartedV7-PP-2026-06-25_20:40:13.md"
)
CONTRA_COSTA_PROVIDER_DIRECTORY_BASE = "https://ihyml0v6d9.execute-api.us-east-1.amazonaws.com/hxprod"
HAP_PROVIDER_DIRECTORY_BASE = "https://provider-directory-r4.api.hap.org"
AMERIHEALTH_CARITAS_PLAN_CODES_BY_ALIAS = {
    "amerihealth caritas dc": "5400",
    "amerihealth caritas district of columbia": "5400",
    "amerihealth caritas de": "7100",
    "amerihealth caritas delaware": "7100",
    "amerihealth caritas la": "2100",
    "amerihealth caritas louisiana": "2100",
    "amerihealth caritas nc": "1200",
    "amerihealth caritas north carolina": "1200",
    "amerihealth caritas nh": "0900",
    "amerihealth caritas new hampshire": "0900",
    "amerihealth caritas oh": "7700",
    "amerihealth caritas ohio": "7700",
    "amerihealth caritas pa": "0500",
    "amerihealth caritas pennsylvania": "0500",
}
AMERIHEALTH_CARITAS_SUPPORTED_RESOURCES = (
    "InsurancePlan",
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
UHC_PROVIDER_DIRECTORY_BASE = "https://flex.optum.com/fhirpublic/R4"
HUMANA_PROVIDER_DIRECTORY_BASE = humana.API_BASE
IEHP_PROVIDER_DIRECTORY_BASE = "https://fhir.iehp.org/provider-directory"
MOLINA_PROVIDER_DIRECTORY_BASE = molina.API_BASE
TMHP_PROVIDER_DIRECTORY_BASE = "https://cmsinterop.tmhp.com/tmhp/fhir/pd/R4"
ARKANSAS_PROVIDER_DIRECTORY_BASE = "https://fite.ar-prd.gw02.abacusinsights.ai/provider-directory"
IOWA_MEDICAID_PROVIDER_DIRECTORY_BASE = "https://fite.ia-prd.gw03.abacusinsights.ai/provider-directory"
PENNSYLVANIA_MEDICAID_PROVIDER_DIRECTORY_BASE = "https://fite.pa-prd.gw03.abacusinsights.ai/provider-directory"
SAN_BERNARDINO_COUNTY_PROVIDER_DIRECTORY_BASE = (
    "https://fhir.netsmartcloud.com/payer/provider-directory/v2/eb7b73e0-836a-4041-9c0c-753079b3518f"
)
SAN_MATEO_COUNTY_PROVIDER_DIRECTORY_BASE = (
    "https://fhir.netsmartcloud.com/payer/provider-directory/v2/1639ac79-9144-4699-a38b-eb956f258677"
)
EL_DORADO_COUNTY_LEGACY_PROVIDER_DIRECTORY_BASE = (
    "https://fhir.netsmartcloud.com/payer/provider-directory/v2/e8c254e2-72ed-4654-8258-02a395017a2a"
)
EL_DORADO_COUNTY_PROVIDER_DIRECTORY_BASE = (
    "https://fhir.netsmartcloud.com/provider/system-access/v2/e8c254e2-72ed-4654-8258-02a395017a2a"
)
EL_DORADO_COUNTY_PROVIDER_DIRECTORY_DOCUMENT_URL = (
    "https://www.eldoradocounty.ca.gov/files/assets/county/v/1/"
    "documents/health-amp-wellbeing/mental-health/"
    "el-dorado-patient-access_provider-directory-api-documentation_30april2026_1.pdf"
)
NETSMART_PROVIDER_DIRECTORY_BASES = frozenset(
    {
        SAN_BERNARDINO_COUNTY_PROVIDER_DIRECTORY_BASE,
        SAN_MATEO_COUNTY_PROVIDER_DIRECTORY_BASE,
        EL_DORADO_COUNTY_PROVIDER_DIRECTORY_BASE,
        EL_DORADO_COUNTY_LEGACY_PROVIDER_DIRECTORY_BASE,
    }
)
DEVOTED_PROVIDER_DIRECTORY_BASE = "https://fhir.devoted.com/fhir"
REVIEWED_PRACTITIONER_ROLE_PARTITION_RESOURCES = {
    "PractitionerRole": {
        "start": "1900-01-01T00:00:00Z",
        "end": "resolved_now",
        "ceiling": 3000,
        "minimum_width_seconds": 0.001,
        "boundary_precision_seconds": 0.001,
        "page_count": 1000,
        "maximum_pages_per_window": 4,
        "volatile_metadata_paths": [],
    }
}
SIMPRA_PROVIDER_DIRECTORY_BASE = "https://data.healthlx.com:8004/SIMPRA"
FLORIDA_BLUE_PROVIDER_DIRECTORY_BASE = "https://apigw.bcbsfl.com/interop/interop-developer-portal/emr/api/v1/fhir"
INDEPENDENCE_PROVIDER_DIRECTORY_BASE = "https://eapics.ibx.com/provider/v1/fhir"
FHIR_OFFSET_PAGINATION_BASES = frozenset(
    {TMHP_PROVIDER_DIRECTORY_BASE, NEBRASKA_DHHS_PROVIDER_DIRECTORY_BASE, kaiser.API_BASE}
)
FHIR_SYNTHETIC_SKIP_PAGINATION_BASES = frozenset(
    {
        ARKANSAS_PROVIDER_DIRECTORY_BASE,
        IOWA_MEDICAID_PROVIDER_DIRECTORY_BASE,
        PENNSYLVANIA_MEDICAID_PROVIDER_DIRECTORY_BASE,
    }
)
FHIR_SYNTHETIC_OFFSET_PAGINATION_BASES = NETSMART_PROVIDER_DIRECTORY_BASES
FHIR_SYNTHETIC_ROW_OFFSET_PAGINATION_BASES = frozenset({source_selection.summacare.API_BASE})
REST_PAGE_PREFETCH_DETERMINISTIC_API_BASES = frozenset(
    FHIR_OFFSET_PAGINATION_BASES
    | FHIR_SYNTHETIC_SKIP_PAGINATION_BASES
    | FHIR_SYNTHETIC_ROW_OFFSET_PAGINATION_BASES
    | {
        SAN_BERNARDINO_COUNTY_PROVIDER_DIRECTORY_BASE,
        SAN_MATEO_COUNTY_PROVIDER_DIRECTORY_BASE,
    }
)
WASHINGTON_PROVIDER_DIRECTORY_BASE = "https://wa.fhir.mhbapp.com/pd/api/v1"
WYOMING_PROVIDER_DIRECTORY_BASE = "https://wy.fhir.mhbapp.com/pd/api/v1"
MAINE_PROVIDER_DIRECTORY_BASE = "https://maineproviderdirectory.verityanalytics.org/fhir"
MISSOURI_PROVIDER_DIRECTORY_BASE = "https://iox.mohealthnet.conduent.com/providerDirectory/api/R4"
UHC_SUPPORTED_RESOURCES = (
    "InsurancePlan",
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
UHC_PLAN_GRAPH_RESOURCE_TYPES = frozenset(UHC_SUPPORTED_RESOURCES)
MAINE_SUPPORTED_RESOURCES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
SCAN_LAST_UPDATED_PARTITION_RESOURCES = {
    resource_type: {
        "start": "1900-01-01T00:00:00Z",
        "end": "resolved_now",
        "ceiling": 1000,
        "minimum_width_seconds": 1,
        "boundary_precision_seconds": 1,
        "page_count": 100,
        "volatile_metadata_paths": [],
    }
    for resource_type in DEFAULT_RESOURCES
}
SCAN_EXPECTED_NONEMPTY_RESOURCES = (
    "InsurancePlan",
    "PractitionerRole",
    "Practitioner",
    "Organization",
    "Location",
    "OrganizationAffiliation",
)
SCAN_PRACTITIONER_ROLE_REVERSE_LOOKUP_PARAMS = {
    "Practitioner": "practitioner",
    "Organization": "organization",
    "Location": "location",
}
STATE_EXPECTED_NONEMPTY_RESOURCES = frozenset({"Location", "Organization", "Practitioner", "PractitionerRole"})
EXPECTED_NONEMPTY_RESOURCES_BY_BASE = {
    ARKANSAS_PROVIDER_DIRECTORY_BASE: STATE_EXPECTED_NONEMPTY_RESOURCES,
    CONTRA_COSTA_PROVIDER_DIRECTORY_BASE: STATE_EXPECTED_NONEMPTY_RESOURCES,
    MAINE_PROVIDER_DIRECTORY_BASE: STATE_EXPECTED_NONEMPTY_RESOURCES,
    MISSOURI_PROVIDER_DIRECTORY_BASE: STATE_EXPECTED_NONEMPTY_RESOURCES,
    NEBRASKA_DHHS_PROVIDER_DIRECTORY_BASE: STATE_EXPECTED_NONEMPTY_RESOURCES,
    TMHP_PROVIDER_DIRECTORY_BASE: STATE_EXPECTED_NONEMPTY_RESOURCES,
    UHC_PROVIDER_DIRECTORY_BASE: STATE_EXPECTED_NONEMPTY_RESOURCES,
    WASHINGTON_PROVIDER_DIRECTORY_BASE: STATE_EXPECTED_NONEMPTY_RESOURCES,
    WYOMING_PROVIDER_DIRECTORY_BASE: STATE_EXPECTED_NONEMPTY_RESOURCES,
}
PAGINATION_CHECKPOINT_API_BASES = frozenset(
    {
        *highmark.API_BASES,
        anthem.API_BASE,
        AETNA_PROVIDER_DIRECTORY_DATA_BASE,
        ALOHR_FHIR_PROVIDER_DIRECTORY_BASE,
        ALOHR_PUBLIC_PROVIDER_DIRECTORY_BASE,
        ARKANSAS_PROVIDER_DIRECTORY_BASE,
        CARESOURCE_PROVIDER_DIRECTORY_BASE,
        CIGNA_PROVIDER_DIRECTORY_BASE,
        christus.API_BASE,
        kaiser.API_BASE,
        "https://api-bcbsal-prd.safhir.io/v1/api/provider-directory",
        *source_selection.BCBS_CHECKPOINT_API_BASES,
        "https://api.capitalbluecrossfhir.com/r4/public-ma",
        "https://api.capitalbluecrossfhir.com/r4/public-chip",
        FLORIDA_BLUE_PROVIDER_DIRECTORY_BASE,
        INDEPENDENCE_PROVIDER_DIRECTORY_BASE,
        HAP_PROVIDER_DIRECTORY_BASE,
        HUMANA_PROVIDER_DIRECTORY_BASE,
        IDAHO_MEDICAID_PROVIDER_DIRECTORY_BASE,
        IEHP_PROVIDER_DIRECTORY_BASE,
        IOWA_MEDICAID_PROVIDER_DIRECTORY_BASE,
        MAINE_PROVIDER_DIRECTORY_BASE,
        MICHIGAN_PROVIDER_DIRECTORY_BASE,
        MISSOURI_PROVIDER_DIRECTORY_BASE,
        MOLINA_PROVIDER_DIRECTORY_BASE,
        pacificsource.API_BASE,
        NEBRASKA_DHHS_PROVIDER_DIRECTORY_BASE,
        PENNSYLVANIA_MEDICAID_PROVIDER_DIRECTORY_BASE,
        SAN_BERNARDINO_COUNTY_PROVIDER_DIRECTORY_BASE,
        SAN_MATEO_COUNTY_PROVIDER_DIRECTORY_BASE,
        EL_DORADO_COUNTY_PROVIDER_DIRECTORY_BASE,
        DEVOTED_PROVIDER_DIRECTORY_BASE,
        selecthealth.API_BASE,
        SIMPRA_PROVIDER_DIRECTORY_BASE,
        CONTRA_COSTA_PROVIDER_DIRECTORY_BASE,
        TMHP_PROVIDER_DIRECTORY_BASE,
        UHC_PROVIDER_DIRECTORY_BASE,
        WASHINGTON_PROVIDER_DIRECTORY_BASE,
        WYOMING_PROVIDER_DIRECTORY_BASE,
    }
)
