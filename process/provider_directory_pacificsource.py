# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Public provider-directory seed metadata, without inferred product membership."""

API_BASE = "https://api.apim.pacificsource.com/fhir/provider/R4"
RESOURCE_SCAN_CONCURRENCY = 2
REQUEST_INTERVAL_SECONDS = 1.0
PRACTITIONER_ROLE_PAGE_COUNT = 5
PRACTITIONER_ROLE_PARTITION_CEILING = 50
STANDARD_PARTITION_PAGE_COUNT = 200
STANDARD_PARTITION_CEILING = 2000
ORGANIZATION_PARTITION_CEILING = 4000


def slot_capacity(directory, url: str, capacity: int) -> int:
    """Cap in-flight PacificSource requests so concurrent scans do not trip gateway 503s."""
    bounded = max(1, capacity)
    if directory._is_url_within_api_base(url, API_BASE):
        return min(bounded, RESOURCE_SCAN_CONCURRENCY)
    return bounded


RESOURCES = (
    "InsurancePlan",
    "PractitionerRole",
    "Practitioner",
    "Organization",
    "Location",
    "HealthcareService",
    "OrganizationAffiliation",
    "Endpoint",
)


def _partition_acquisition() -> dict:
    """Keep cursor chains bounded under the existing exhaustive verifier."""
    return {
        "enabled": True,
        "resources": {
            resource: {
                "start": "1900-01-01T00:00:00Z",
                "end": "resolved_now",
                "ceiling": (
                    PRACTITIONER_ROLE_PARTITION_CEILING
                    if resource == "PractitionerRole"
                    else ORGANIZATION_PARTITION_CEILING
                    if resource == "Organization"
                    else STANDARD_PARTITION_CEILING
                ),
                "minimum_width_seconds": 1,
                "boundary_precision_seconds": 1,
                "page_count": (
                    PRACTITIONER_ROLE_PAGE_COUNT if resource == "PractitionerRole" else STANDARD_PARTITION_PAGE_COUNT
                ),
                "census_mode": "unfiltered-leaf-sum-v1",
                "volatile_metadata_paths": [],
            }
            for resource in (
                "Practitioner",
                "Location",
                "Organization",
                "HealthcareService",
                "PractitionerRole",
            )
        },
    }


def _page_count_caps() -> dict[str, int]:
    """Return per-resource page limits matching the gateway's observed bounds."""
    return {
        **{resource: 100 for resource in RESOURCES},
        **{
            resource: STANDARD_PARTITION_PAGE_COUNT
            for resource in (
                "Practitioner",
                "Location",
                "Organization",
                "HealthcareService",
                "InsurancePlan",
            )
        },
        "PractitionerRole": PRACTITIONER_ROLE_PAGE_COUNT,
        "OrganizationAffiliation": 50,
    }


def seed_rows() -> list[dict]:
    """Keep the public directory distinct from historical product aliases."""
    return [
        {
            "id": "pacificsource-provider-directory",
            "org_name": "PacificSource",
            "plan_name": None,
            "api_base": API_BASE,
            "endpoint_insurance_plan": f"{API_BASE}/InsurancePlan?_format=json",
            "endpoint_practitioner": f"{API_BASE}/Practitioner?_format=json",
            "endpoint_organization": f"{API_BASE}/Organization?_format=json",
            "endpoint_location": f"{API_BASE}/Location?_format=json",
            "endpoint_practitioner_role": f"{API_BASE}/PractitionerRole?_format=json",
            "endpoint_healthcare_service": f"{API_BASE}/HealthcareService?_format=json",
            "endpoint_organization_affiliation": f"{API_BASE}/OrganizationAffiliation?_format=json",
            "endpoint_endpoint": f"{API_BASE}/Endpoint?_format=json",
            "auth_type": "none",
            "last_validated_status": "valid",
            "requires_registration": False,
            "requires_api_key": False,
            "fhir_version": "4.0.1",
            "source": "pacificsource-provider-directory",
            "source_url": "https://pacificsource.com/resources/interoperability-and-transparency/developer-access-instructions",
            "metadata_json": {
                "provider_directory_supported_resources": list(RESOURCES),
                "provider_directory_fully_enumerable_resources": list(RESOURCES),
                "provider_directory_expected_nonempty_resources": [
                    resource for resource in RESOURCES if resource != "Endpoint"
                ],
                "provider_directory_resource_page_count_caps": _page_count_caps(),
                "provider_directory_resource_scan_concurrency": RESOURCE_SCAN_CONCURRENCY,
                "provider_directory_request_interval_seconds": REQUEST_INTERVAL_SECONDS,
                "provider_directory_opaque_cursor_census": True,
                "provider_directory_last_updated_partition_acquisition": _partition_acquisition(),
                "provider_directory_probe_resource": "Practitioner",
                "provider_directory_resource_count_estimates": {
                    "Practitioner": 3931561,
                    "Location": 1608471,
                    "HealthcareService": 99422,
                    "PractitionerRole": 96289,
                    "Organization": 78161,
                    "InsurancePlan": 7379,
                    "OrganizationAffiliation": 3134,
                    "Endpoint": 0,
                },
                "provider_directory_coverage_mode": "carrier_directory",
                "provider_directory_directory_scope": "carrier",
                "provider_directory_plan_provenance_neutralized": True,
                "provider_directory_acquisition_enabled": True,
            },
        }
    ]
