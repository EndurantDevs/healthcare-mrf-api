# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Route visibility and query-parser exceptions for OpenAPI parity tests."""

from copy import deepcopy
from functools import lru_cache
from pathlib import Path

import yaml


@lru_cache(maxsize=1)
def _parse_openapi_document(text: str) -> dict:
    return yaml.safe_load(text)


def load_openapi_document(path: Path) -> dict:
    """Reuse parsing for current file contents while keeping callers independent."""
    return deepcopy(_parse_openapi_document(path.read_text(encoding="utf-8")))


HIDDEN_RUNTIME_ALIASES = {
    # Control-authenticated candidate validation is intentionally excluded
    # from the public OpenAPI contract.
    ("get", "/pricing/providers/audit-search-by-procedure"),
    ("post", "/pricing/providers/audit-source-witness-batch"),
    ("get", "/pricing/physicians"),
    ("get", "/pricing/physicians/{npi}"),
    ("get", "/pricing/physicians/{npi}/score"),
    ("get", "/pricing/physicians/{npi}/services"),
    ("get", "/pricing/physicians/{npi}/services/{code_system}/{code}"),
    (
        "get",
        "/pricing/physicians/{npi}/services/{code_system}/{code}/estimated-cost-level",
    ),
    ("get", "/pricing/physicians/{npi}/services/{code_system}/{code}/locations"),
    ("get", "/pricing/services/autocomplete"),
    ("get", "/pricing/services/resolve"),
    ("get", "/pricing/drugs/autocomplete"),
    ("get", "/pricing/drugs/resolve"),
    ("get", "/pricing/prescriptions/resolve"),
    ("get", "/pricing/medications/autocomplete"),
    ("get", "/pricing/providers/by-service"),
    ("get", "/pricing/physicians/by-service"),
    ("get", "/pricing/providers/by-drug"),
    ("get", "/pricing/physicians/by-prescription"),
    ("get", "/pricing/physicians/by-drug"),
    ("get", "/pricing/physicians/{npi}/prescriptions"),
    ("get", "/pricing/physicians/{npi}/prescriptions/{rx_code_system}/{rx_code}"),
}
ROUTE_QUERY_PARAM_ADDITIONS = {
    # The market route delegates these reads to _market_list_request.
    ("get", "/reports/pharmacies/markets"): {
        "as_of",
        "chain",
        "city",
        "county",
        "include_staffing",
        "limit",
        "offset",
        "order",
        "page",
        "page_size",
        "scope",
        "sort",
        "start",
        "state",
        "zip",
    },
    # The detail wrapper delegates native arguments to read_npi_detail.
    ("get", "/npi/id/{npi}"): {
        "address_grouping",
        "address_key",
        "address_limit",
        "address_offset",
        "address_site_key",
        "debug",
        "extra_info",
        "force_address_update",
        "include_address_total",
        "include_evidence",
        "include_profile",
        "include_sources",
        "include_telehealth",
        "lookup_stored_geocode",
        "min_address_score",
        "healthporta_plan_id",
        "healthporta_plan_ids",
        "plan_release_id",
        "plan_release_ids",
        "show",
        "strict_address_score",
        "sync_geocode",
        "view",
    },
    # The profile handler delegates query-parameter extraction to _provider_profile_query_args.
    ("get", "/npi/id/{npi}/profile"): {
        "categories",
        "category",
        "debug",
        "generation_id",
        "include_evidence",
        "include_sensitive",
        "include_sources",
        "include_telehealth",
        "limit",
        "min_address_score",
        "offset",
        "strict_address_score",
    },
    # Registry parsers reject unknown/duplicate fields before reading a snapshot.
    ("get", "/registry/manage/{kind}"): {"limit", "offset", "record_ids", "custom_revision"},
    ("get", "/registry/manage/{kind}/{record_id}"): {"custom_revision"},
    ("get", "/registry/manage/{kind}/{record_id}/history"): {"limit", "offset"},
    ("get", "/registry/publication/approved-companies"): {"limit", "offset", "approved_revision"},
    ("get", "/registry/serving/manifest"): {"network_generation"},
    ("get", "/registry/serving/networks/stats"): {
        "network_ids",
        "network_generation",
        "include_states",
        "include_specialties",
        "include_state_specialties",
        "state",
        "specialty_kind",
        "specialty_key",
    },
    ("get", "/plan/network/id/{checksum}"): {"network_ids", "network_generation"},
    ("get", "/registry/serving/providers"): {
        "network_ids",
        "network_generation",
        "healthporta_plan_id",
        "healthporta_plan_ids",
        "plan_release_id",
        "plan_release_ids",
        "min_address_score",
        "include_telehealth",
        "membership_level",
        "limit",
        "offset",
        "location_id",
        "lat",
        "long",
        "radius_miles",
    },
    ("get", "/registry/serving/providers/{provider_system}/{provider_id}"): {
        "network_ids",
        "network_generation",
        "healthporta_plan_id",
        "healthporta_plan_ids",
        "plan_release_id",
        "plan_release_ids",
        "min_address_score",
        "include_telehealth",
        "location_id",
        "lat",
        "long",
        "radius_miles",
    },
    ("get", "/npi/all"): {
        "plan_release_ids",
        "healthporta_plan_id",
        "healthporta_plan_ids",
    },
    ("get", "/npi/near/"): {
        "plan_release_ids",
        "healthporta_plan_id",
        "healthporta_plan_ids",
    },
    ("get", "/npi/plans_by_npi/{npi}"): {
        "year",
        "plan_release_id",
        "plan_release_ids",
        "healthporta_plan_id",
        "healthporta_plan_ids",
    },
    ("get", "/issuer/registry"): {"issuer_ids", "reporting_year"},
    # The shared directory request parser validates these outside the route AST.
    ("get", "/provider-directory/entities/{kind}"): {
        "source_id",
        "generation_id",
        "limit",
        "cursor",
        "network_ids",
        "network_generation",
    },
    ("get", "/provider-directory/entities/{kind}/{entity_id}"): {
        "source_id",
        "generation_id",
        "network_ids",
        "network_generation",
    },
    ("get", "/provider-directory/entities/{kind}/{entity_id}/relationships"): {
        "source_id",
        "generation_id",
        "limit",
        "cursor",
        "network_ids",
        "network_generation",
    },
    ("get", "/hospital-prices/facilities"): {
        "city",
        "cursor",
        "include_metadata",
        "include_quality",
        "limit",
        "published",
        "q",
        "state",
        "zip_code",
    },
    ("get", "/hospital-prices/facilities/{hospital_id}/quality"): {
        "condition",
        "domain",
        "measure_id",
        "performance_tier",
    },
    ("get", "/care-compare/facilities"): {
        "city",
        "condition",
        "facility_type",
        "has_hospital_prices",
        "limit",
        "max_stars",
        "measure_id",
        "min_patient_experience_stars",
        "min_stars",
        "offset",
        "performance_tier",
        "q",
        "sort",
        "state",
        "zip",
    },
    ("get", "/care-compare/facilities/{medicare_ccn}"): {
        "condition",
        "domain",
        "facility_type",
        "measure_id",
        "performance_tier",
    },
    ("get", "/care-compare/by-npi/{npi}"): {
        "condition",
        "domain",
        "facility_type",
        "include_measures",
    },
    ("get", "/care-compare/measures"): {
        "condition",
        "domain",
        "facility_type",
        "limit",
        "q",
    },
    ("get", "/care-compare/compare"): {
        "code",
        "code_type",
        "condition",
        "limit",
        "min_stars",
        "sort",
        "state",
        "zip",
    },
    ("get", "/hospital-prices/facilities/{hospital_id}/payer-plans"): {
        "cursor",
        "limit",
        "payer_name",
        "plan_name",
        "version_id",
    },
    # The taxonomy filter helper parses these outside the decorated route's AST.
    ("get", "/nucc/all"): {"code", "q"},
    # The source-hidden request helper validates the bounded query outside the
    # decorated hospital-price route's AST.
    ("get", "/hospital-prices/facilities/{hospital_id}/prices"): {
        "code",
        "code_type",
        "cursor",
        "limit",
        "payer_name",
        "plan_missing",
        "plan_name",
        "version_id",
    },
    ("get", "/hospital-prices/analytics/procedures"): {
        "code",
        "code_type",
        "state",
    },
    # The shared specialty-filter helper parses these outside the decorated
    # group-plan route's AST.
    ("get", "/pricing/group-plan-providers"): {
        "classification",
        "include_subspecialties",
        "primary_only",
        "specialty",
        "taxonomy_codes",
    },
    # The gateway resolves the public plan ID, while the isolated helper parses
    # the internal selector and cursor outside the legacy handler's AST.
    ("get", "/pricing/providers/search-by-procedure"): {
        "billing_entity_ref",
        "cursor",
        "healthporta_plan_id",
    },
    ("get", "/formulary/fhir/"): {"cursor", "limit"},
    ("get", "/formulary/fhir/{formulary_id}/aliases"): {
        "cursor",
        "limit",
    },
    ("get", "/formulary/fhir/{formulary_id}/aliases/{alias_id}/drugs"): {
        "cursor",
        "limit",
        "ndc11",
        "prior_authorization",
        "quantity_limit",
        "rxnorm_id",
        "step_therapy",
        "tier",
    },
    # The market-list parser is extracted from the decorated route so the
    # route remains within the readability budget.
    ("get", "/reports/pharmacies/markets"): {
        "as_of",
        "chain",
        "city",
        "county",
        "include_staffing",
        "limit",
        "offset",
        "order",
        "page",
        "page_size",
        "scope",
        "sort",
        "start",
        "state",
        "zip",
    },
}
for _address_route in (
    "/npi/match-candidates",
    "/npi/id/{npi}",
    "/npi/id/{npi}/profile",
    "/registry/serving/providers",
    "/registry/serving/providers/{provider_system}/{provider_id}",
    "/pharmacy-license/pharmacies/{npi}",
    "/hospital-prices/facilities",
    "/reports/pharmacies/markets",
    "/reports/pharmacies/markets/{market_id}",
    "/reports/pharmacies/rankings/access",
    "/reports/pharmacies/chains/summary",
    "/reports/pharmacies/state-stats",
    "/reports/pharmacies/{npi}/market-context",
):
    ROUTE_QUERY_PARAM_ADDITIONS.setdefault(("get", _address_route), set()).add("min_address_sources")

ROUTE_QUERY_PARAM_REMOVALS = {
    # Billing search and state cursors are canonical-path-only at runtime.
    ("get", "/pricing/providers/by-procedure"): {
        "billing_entity_ref",
        "cursor",
    },
}
