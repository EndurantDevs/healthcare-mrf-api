# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Humana directory gateway and collection-scoped continuations."""

from urllib.parse import parse_qs

API_BASE = "https://apis.humana.com/v1/provider-directory-fhir"
LEGACY_BASE = "https://fhir.humana.com/api"
KEY_HEADER = "X-APIKEY"
RESOURCES = ("HealthcareService", "InsurancePlan", "Location", "Organization", "Practitioner", "PractitionerRole")
REQUEST_PATHS = frozenset(f"{API_BASE}/{name}" for name in (*RESOURCES, "metadata"))


def next_url(current_url: str, link: str) -> str:
    """Replace only the retired collection prefix, preserving the opaque query verbatim."""
    collection = current_url.partition("?")[0]
    resource = collection.rsplit("/", 1)[-1]
    target, _, query = link.partition("?")
    if (
        resource not in RESOURCES
        or collection != f"{API_BASE}/{resource}"
        or target not in {collection, f"{LEGACY_BASE}/{resource}", ""}
        or "#" in link
        or "\\" in link
        or any(ord(char) < 33 or ord(char) > 126 for char in link)
    ):
        raise ValueError("untrusted_pagination_link")
    tokens = parse_qs(query, keep_blank_values=True).get("_continuationToken", [])
    if len(tokens) != 1 or not tokens[0]:
        raise ValueError("untrusted_pagination_link")
    return f"{collection}?{query}"


def gateway_override(directory, seed_row_by_field):
    """Keep the original source identity while using the gateway's searchable collections."""
    supported_resources = list(RESOURCES)
    return {
        "api_base": API_BASE,
        "canonical_api_base": API_BASE,
        "source_identity_api_base": LEGACY_BASE,
        "plan_name": None,
        "requires_registration": True,
        "requires_api_key": True,
        "auth_type": "api_key",
        "last_validated_status": "valid",
        "endpoints": {
            field: f"{API_BASE}/{resource}?_total=none" if resource in RESOURCES else None
            for resource, field in directory.RESOURCE_ENDPOINT_FIELDS.items()
        },
        "metadata": {
            "provider_directory_override": "humana_directory_gateway",
            "provider_directory_override_reason": "Carrier-wide FHIR gateway with API key access.",
            "provider_directory_previous_api_base": directory._clean_text(seed_row_by_field.get("api_base")),
            "provider_directory_confirmed_base": API_BASE,
            "provider_directory_confirmed_metadata_url": f"{API_BASE}/metadata",
            "provider_directory_supported_resources": supported_resources,
            "provider_directory_fully_enumerable_resources": supported_resources,
            "provider_directory_expected_nonempty_resources": supported_resources,
            "provider_directory_coverage_mode": "carrier_directory",
            "provider_directory_directory_scope": "carrier",
            "provider_directory_plan_provenance_neutralized": True,
            "provider_directory_acquisition_enabled": True,
            "provider_directory_original_alias": {
                "org_name": directory._clean_text(seed_row_by_field.get("org_name")),
                "plan_name": directory._clean_text(seed_row_by_field.get("plan_name")),
                "api_base": directory._canonical_base(seed_row_by_field.get("api_base")),
            },
        },
    }


def _smaller_continuation(url, payload):
    """Change only a literal page size, keeping the issued cursor byte for byte."""
    fault = payload.get("fault") if isinstance(payload, dict) else None
    detail = fault.get("detail") if isinstance(fault, dict) else None
    if not isinstance(detail, dict) or detail.get("errorcode") != "protocol.http.TooBigBody":
        return None
    try:
        next_url(url, url)
    except ValueError:
        return None
    collection, _, query = url.partition("?")
    counts = parse_qs(query, keep_blank_values=True).get("_count", [])
    if len(counts) != 1 or counts[0] not in {"100", "10"}:
        return None
    parts = query.split("&")
    field = f"_count={counts[0]}"
    if field not in parts:
        return None
    parts[parts.index(field)] = "_count=10" if counts[0] == "100" else "_count=1"
    return f"{collection}?{'&'.join(parts)}"


async def retry_oversized_page(directory, source, url, result, timeout):
    """Retry a gateway size fault through normal admission, stopping at one resource."""
    base = directory._canonical_base(source.get("canonical_api_base") or source.get("api_base"))
    if base != API_BASE:
        return result
    while result[0] == 502 and result[2] is None and directory._source_retry_after_seconds(result[1]) is None:
        smaller = _smaller_continuation(url, result[1])
        if not smaller:
            break
        elapsed = result[3]
        url = smaller
        result = await directory._fetch_source_json_once(source, url, timeout=timeout)
        result = directory._source_fetch_result_with_elapsed(result, elapsed + result[3])
    return result
