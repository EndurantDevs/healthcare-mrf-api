# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SCAN and UHC adaptive partition planning, identity, and checkpoint persistence."""

from __future__ import annotations

import hashlib
import string
import urllib.parse
from typing import Any

from db.models import ProviderDirectoryReverseLookupCheckpoint, db
from process import provider_directory_postal_checkpoint as postal_checkpoint
from process import provider_directory_uhc_scan as uhc_scan
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.reverse_lookup.partition_config import _resource_start_url
from process.provider_directory_fetch_types import PartitionFetchState

__all__ = (
    "SCAN_SEARCH_ALPHABET",
    "UHC_ADAPTIVE_PARTITION_DEFAULT_MAX_PREFIX_LENGTH",
    "UHC_ADAPTIVE_PARTITION_TOTAL_CAP",
    "UHC_NAME_ROOT_ALPHABET",
    "UHC_PARTITION_CHECKPOINT_TYPE",
    "UHC_PLAN_GRAPH_FETCH_MODE",
    "UHC_PLAN_GRAPH_INCOMPLETE_ERROR",
    "UHC_PLAN_GRAPH_STRATEGY_VERSION",
    "UHC_POSTAL_ROOT_ALPHABET",
    "UHC_ROLE_POSTAL_CHECKPOINT_TYPE",
    "UHC_TEXT_SEARCH_ALPHABET",
    "_bundle_total",
    "_flush_partition_checkpoints",
    "_is_uhc_partition_cap_exhausted",
    "_is_uhc_role_postal_partition_enabled",
    "_is_uhc_role_zip_cap_hit",
    "_load_partition_checkpoints",
    "_partition_checkpoint_flush_rows",
    "_partitioned_resource_start_urls",
    "_record_partition_checkpoint",
    "_scan_partition_values",
    "_uhc_adaptive_partition_child_urls",
    "_uhc_exact_partition_entries",
    "_uhc_location_partition_predicate_error",
    "_uhc_partition_checkpoint_type",
    "_uhc_partition_identity",
    "_uhc_partition_residual_error",
    "_uhc_provider_directory_partition_values",
    "_uhc_query_prefix",
    "_uhc_role_postal_checkpoint_type",
    "_uhc_role_postal_prefix",
    "_url_with_query_item",
    "_url_with_replaced_query_item",
)

SCAN_SEARCH_ALPHABET = tuple("ABCDEFGHIJKLMNOPQRSTUVWXYZ")
# Optum treats blank and comma-only searches as unfiltered and returns HTTP 500
# for apostrophes. Space, hyphen, and period work after a nonempty prefix.
UHC_NAME_ROOT_ALPHABET = tuple(string.ascii_uppercase + string.digits)
UHC_TEXT_SEARCH_ALPHABET = tuple(string.ascii_uppercase + string.digits + " -.")
UHC_POSTAL_ROOT_ALPHABET = tuple("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ")
UHC_ADAPTIVE_PARTITION_TOTAL_CAP = 10000
UHC_ADAPTIVE_PARTITION_DEFAULT_MAX_PREFIX_LENGTH = 4
UHC_ROLE_POSTAL_CHECKPOINT_TYPE = "PractitionerRolePostalPrefix"
UHC_PARTITION_CHECKPOINT_TYPE = "UHCPartition"
UHC_PLAN_GRAPH_STRATEGY_VERSION = "provider-directory-uhc-plan-graph-v1"
UHC_PLAN_GRAPH_FETCH_MODE = "plan_graph"
UHC_PLAN_GRAPH_INCOMPLETE_ERROR = "provider_directory_uhc_plan_graph_incomplete"


def _scan_partition_values(resource_type: str) -> tuple[tuple[str, str], ...]:
    alphabet = monolith_override("SCAN_SEARCH_ALPHABET", SCAN_SEARCH_ALPHABET)
    if resource_type == "Practitioner":
        two_letter_prefixes = tuple(("family", first + second) for first in alphabet for second in alphabet)
        exact_single_letters = tuple(("family:exact", letter) for letter in alphabet)
        apostrophe_prefixes = tuple(("family", letter + "'") for letter in alphabet)
        return two_letter_prefixes + exact_single_letters + apostrophe_prefixes
    if resource_type == "Organization":
        letter_prefixes = tuple(("name", first + second) for first in alphabet for second in alphabet)
        numeric_prefixes = tuple(("name", digit) for digit in "0123456789")
        return letter_prefixes + numeric_prefixes
    if resource_type == "Location":
        return tuple(("name", value) for value in alphabet)
    return ()


def _uhc_provider_directory_partition_values(resource_type: str) -> tuple[tuple[str, str], ...]:
    name_alphabet = monolith_override("UHC_NAME_ROOT_ALPHABET", UHC_NAME_ROOT_ALPHABET)
    if resource_type == "Practitioner":
        return tuple(("family", prefix) for prefix in name_alphabet)
    if resource_type == "Organization":
        return tuple(("name", prefix) for prefix in name_alphabet)
    uhc_scan_mod = monolith_override("uhc_scan", uhc_scan)
    if postal_param := uhc_scan_mod.POSTAL_SEARCH_PARAMS.get(resource_type):
        postal_alphabet = monolith_override("UHC_POSTAL_ROOT_ALPHABET", UHC_POSTAL_ROOT_ALPHABET)
        return tuple((postal_param, prefix) for prefix in postal_alphabet)
    return ()


def _url_with_query_item(url: str, key: str, value: str) -> str:
    parsed = urllib.parse.urlsplit(url)
    query_items = urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
    if not any(item_key == key for item_key, _item_value in query_items):
        query_items.append((key, value))
    query = urllib.parse.urlencode(query_items, doseq=True)
    return urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, parsed.path, query, parsed.fragment))


def _url_with_replaced_query_item(url: str, key: str, value: str) -> str:
    parsed = urllib.parse.urlsplit(url)
    query_items = [
        (item_key, item_value)
        for item_key, item_value in urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
        if item_key != key
    ]
    query_items.append((key, value))
    query = urllib.parse.urlencode(query_items, doseq=True)
    return urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, parsed.path, query, parsed.fragment))


def _bundle_total(payload: dict[str, Any]) -> int | None:
    total = payload.get("total")
    if total is None:
        return None
    try:
        return int(total)
    except TypeError, ValueError:
        return None


def _uhc_query_prefix(query_by_name: dict[str, str], parameter_name: str) -> str | None:
    """Return a nonempty search prefix without stripping significant spaces."""
    value = query_by_name.get(parameter_name)
    return value if isinstance(value, str) and value else None


def _uhc_adaptive_partition_child_urls(
    source_record: dict[str, Any],
    resource_type: str,
    url: str,
    bundle_payload: dict[str, Any],
) -> list[str]:
    api_base = monolith_attr("_canonical_base")(
        source_record.get("canonical_api_base") or source_record.get("api_base")
    )
    if api_base != monolith_attr("UHC_PROVIDER_DIRECTORY_BASE"):
        return []
    query_items = urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query, keep_blank_values=True)
    query_by_name = dict(query_items)
    if monolith_attr("_has_fhir_continuation_query")(url):
        return []
    uhc_scan_mod = monolith_override("uhc_scan", uhc_scan)
    search_param = {"Practitioner": "family", "Organization": "name", **uhc_scan_mod.POSTAL_SEARCH_PARAMS}.get(
        resource_type
    )
    total = monolith_override("_bundle_total", _bundle_total)(bundle_payload)
    prefix = monolith_override("_uhc_query_prefix", _uhc_query_prefix)(query_by_name, search_param or "")
    total_cap = monolith_override("UHC_ADAPTIVE_PARTITION_TOTAL_CAP", UHC_ADAPTIVE_PARTITION_TOTAL_CAP)
    max_prefix_len = monolith_override(
        "UHC_ADAPTIVE_PARTITION_DEFAULT_MAX_PREFIX_LENGTH",
        UHC_ADAPTIVE_PARTITION_DEFAULT_MAX_PREFIX_LENGTH,
    )
    if not search_param or total is None or total < total_cap or not prefix:
        return []
    if resource_type in uhc_scan_mod.POSTAL_SEARCH_PARAMS:
        child_prefixes = uhc_scan_mod.postal_child_prefixes(prefix)
    elif len(prefix) < max_prefix_len:
        text_alphabet = monolith_override("UHC_TEXT_SEARCH_ALPHABET", UHC_TEXT_SEARCH_ALPHABET)
        child_prefixes = [prefix + character for character in text_alphabet]
    else:
        child_prefixes = []
    replace_query = monolith_override("_url_with_replaced_query_item", _url_with_replaced_query_item)
    return [replace_query(url, search_param, child_prefix) for child_prefix in child_prefixes]


def _uhc_location_partition_predicate_error(
    source_record: dict[str, Any],
    resource_type: str,
    url: str,
    bundle_payload: dict[str, Any],
) -> str | None:
    return monolith_override("uhc_scan", uhc_scan).location_partition_predicate_error(
        monolith_module(),
        source_record,
        resource_type,
        url,
        bundle_payload,
    )


def _uhc_exact_partition_entries(
    resource_type: str,
    partition_start_url: str,
    bundle_payload: dict[str, Any],
) -> list[dict[str, Any]] | None:
    """Keep exact parent-prefix rows while longer values move to child searches."""
    clean_text = monolith_attr("_clean_text")
    query_by_name = dict(
        urllib.parse.parse_qsl(
            urllib.parse.urlsplit(partition_start_url).query,
            keep_blank_values=True,
        )
    )
    search_param = {"Practitioner": "family", "Organization": "name"}.get(resource_type)
    if not search_param:
        return None
    expected_value = monolith_override("_uhc_query_prefix", _uhc_query_prefix)(query_by_name, search_param)
    exact_entries: list[dict[str, Any]] = []
    for entry in monolith_attr("_bundle_entries")(bundle_payload):
        resource = entry.get("resource")
        if not isinstance(resource, dict) or resource.get("resourceType") != resource_type:
            continue
        candidate_values: list[str | None]
        if resource_type == "Practitioner":
            candidate_values = [
                clean_text(name.get("family")) for name in resource.get("name", []) if isinstance(name, dict)
            ]
        else:
            candidate_values = [
                clean_text(resource.get("name")),
                *[clean_text(alias) for alias in resource.get("alias", []) if isinstance(alias, str)],
            ]
        if expected_value is None:
            is_exact_match = any(not candidate_value for candidate_value in candidate_values)
        else:
            expected_casefold = expected_value.casefold()
            is_exact_match = any(
                candidate_value is not None and candidate_value.casefold() == expected_casefold
                for candidate_value in candidate_values
            )
        if is_exact_match:
            exact_entries.append(entry)
    return exact_entries


def _is_uhc_role_zip_cap_hit(
    source: dict[str, Any],
    resource_type: str,
    url: str,
    payload: dict[str, Any],
) -> bool:
    if resource_type != "PractitionerRole" or not monolith_override(
        "_is_uhc_role_postal_partition_enabled", _is_uhc_role_postal_partition_enabled
    )(source):
        return False
    query_by_name = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query, keep_blank_values=True))
    if monolith_attr("_has_fhir_continuation_query")(url):
        return False
    prefix = monolith_attr("_clean_text")(query_by_name.get("location.address-postalcode"))
    total_cap = monolith_override("UHC_ADAPTIVE_PARTITION_TOTAL_CAP", UHC_ADAPTIVE_PARTITION_TOTAL_CAP)
    bundle_total = monolith_override("_bundle_total", _bundle_total)
    return bool(
        prefix
        and not monolith_override("uhc_scan", uhc_scan).postal_child_prefixes(prefix)
        and (bundle_total(payload) or 0) >= total_cap
    )


def _is_uhc_partition_cap_exhausted(
    source_record: dict[str, Any],
    url: str,
    payload: dict[str, Any],
) -> bool:
    api_base = monolith_attr("_canonical_base")(
        source_record.get("canonical_api_base") or source_record.get("api_base")
    )
    if api_base != monolith_attr("UHC_PROVIDER_DIRECTORY_BASE"):
        return False
    total_cap = monolith_override("UHC_ADAPTIVE_PARTITION_TOTAL_CAP", UHC_ADAPTIVE_PARTITION_TOTAL_CAP)
    bundle_total = monolith_override("_bundle_total", _bundle_total)
    return not monolith_attr("_has_fhir_continuation_query")(url) and (bundle_total(payload) or 0) >= total_cap


def _is_uhc_role_postal_partition_enabled(source: dict[str, Any]) -> bool:
    api_base = monolith_attr("_canonical_base")(source.get("canonical_api_base") or source.get("api_base"))
    if api_base != monolith_attr("UHC_PROVIDER_DIRECTORY_BASE"):
        return False
    return bool(monolith_attr("DEFAULT_UHC_ROLE_POSTAL_PARTITIONS_ENABLED"))


def _uhc_partition_residual_error(
    source_record: dict[str, Any],
    resource_type: str,
) -> str | None:
    api_base = monolith_attr("_canonical_base")(
        source_record.get("canonical_api_base") or source_record.get("api_base")
    )
    if api_base != monolith_attr("UHC_PROVIDER_DIRECTORY_BASE"):
        return None
    if resource_type == "PractitionerRole" and not monolith_override(
        "_is_uhc_role_postal_partition_enabled", _is_uhc_role_postal_partition_enabled
    )(source_record):
        return None
    return {
        "Practitioner": "uhc_practitioner_name_residual_unverified",
        "PractitionerRole": "uhc_practitionerrole_residual_unverified",
        "Organization": "uhc_organization_name_residual_unverified",
        "Location": "uhc_location_state_residual_unverified",
    }.get(resource_type)


def _uhc_role_postal_checkpoint_type(
    source_record: dict[str, Any],
    source_ids: list[str] | tuple[str, ...] | None = None,
) -> str:
    scoped_source_ids = source_ids or source_record.get("_partition_checkpoint_source_ids")
    if isinstance(scoped_source_ids, str):
        scoped_source_ids = (scoped_source_ids,)
    if not scoped_source_ids:
        scoped_source_ids = (monolith_attr("_clean_text")(source_record.get("source_id")) or "canonical",)
    scope_payload = "\x1f".join(sorted(set(scoped_source_ids)))
    scope_hash = monolith_override("hashlib", hashlib).sha256(scope_payload.encode("utf-8")).hexdigest()[:16]
    checkpoint_prefix = monolith_override("UHC_ROLE_POSTAL_CHECKPOINT_TYPE", UHC_ROLE_POSTAL_CHECKPOINT_TYPE)
    return f"{checkpoint_prefix}:{scope_hash}"


def _uhc_partition_checkpoint_type(
    source_record: dict[str, Any],
    resource_type: str,
) -> str | None:
    api_base = monolith_attr("_canonical_base")(
        source_record.get("canonical_api_base") or source_record.get("api_base")
    )
    if api_base != monolith_attr("UHC_PROVIDER_DIRECTORY_BASE") or resource_type not in {
        "Practitioner",
        "PractitionerRole",
        "Organization",
        "Location",
        "OrganizationAffiliation",
    }:
        return None
    if resource_type == "PractitionerRole" and not monolith_override(
        "_is_uhc_role_postal_partition_enabled", _is_uhc_role_postal_partition_enabled
    )(source_record):
        return None
    role_checkpoint_fn = monolith_override("_uhc_role_postal_checkpoint_type", _uhc_role_postal_checkpoint_type)
    if resource_type == "PractitionerRole":
        return role_checkpoint_fn(source_record)
    role_checkpoint_type = role_checkpoint_fn(source_record)
    scope_hash = role_checkpoint_type.rsplit(":", 1)[-1]
    checkpoint_prefix = monolith_override("UHC_PARTITION_CHECKPOINT_TYPE", UHC_PARTITION_CHECKPOINT_TYPE)
    return f"{checkpoint_prefix}:{resource_type}:{scope_hash}"


def _uhc_partition_identity(
    source_record: dict[str, Any],
    resource_type: str,
    request_url: str,
) -> str | None:
    api_base = monolith_attr("_canonical_base")(
        source_record.get("canonical_api_base") or source_record.get("api_base")
    )
    if api_base != monolith_attr("UHC_PROVIDER_DIRECTORY_BASE"):
        return None
    query_by_name = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(request_url).query, keep_blank_values=True))
    if monolith_attr("_has_fhir_continuation_query")(request_url):
        return None
    if resource_type == "PractitionerRole":
        if not monolith_override("_is_uhc_role_postal_partition_enabled", _is_uhc_role_postal_partition_enabled)(
            source_record
        ):
            return None
        return monolith_attr("_clean_text")(query_by_name.get("location.address-postalcode"))
    partition_params = {
        "Practitioner": ("family",),
        "Organization": ("name",),
        "Location": ("address-postalcode",),
        "OrganizationAffiliation": ("location.address-postalcode",),
    }.get(resource_type)
    if not partition_params:
        return None
    query_prefix = monolith_override("_uhc_query_prefix", _uhc_query_prefix)
    identity_items = [
        (parameter_name, parameter_value)
        for parameter_name in partition_params
        if (parameter_value := query_prefix(query_by_name, parameter_name))
    ]
    required_parameter_name = partition_params[0]
    if not identity_items or identity_items[0][0] != required_parameter_name:
        return None
    return urllib.parse.urlencode(identity_items)


def _uhc_role_postal_prefix(
    source_record: dict[str, Any],
    resource_type: str,
    request_url: str,
) -> str | None:
    if resource_type != "PractitionerRole":
        return None
    return monolith_override("_uhc_partition_identity", _uhc_partition_identity)(
        source_record,
        resource_type,
        request_url,
    )


def _partition_checkpoint_flush_rows() -> int:
    return max(1, monolith_attr("DEFAULT_PARTITION_CHECKPOINT_FLUSH_ROWS"))


async def _load_partition_checkpoints(
    source_record: dict[str, Any],
    resource_type: str,
    run_id: str | None,
) -> set[str]:
    if not run_id:
        return set()
    canonical_api_base = monolith_attr("_canonical_base")(
        source_record.get("canonical_api_base") or source_record.get("api_base")
    )
    checkpoint_owner_run_id = monolith_attr("_partition_checkpoint_owner_run_id")(source_record, run_id)
    checkpoint_type = monolith_override("_uhc_partition_checkpoint_type", _uhc_partition_checkpoint_type)(
        source_record, resource_type
    )
    if not canonical_api_base or not checkpoint_owner_run_id or not checkpoint_type:
        return set()
    checkpoint_ref = monolith_attr("_qt")(
        monolith_attr("_schema")(), ProviderDirectoryReverseLookupCheckpoint.__tablename__
    )
    checkpoint_rows = await monolith_override("db", db).all(
        f"""
        SELECT seed_resource_id
          FROM {checkpoint_ref}
         WHERE canonical_api_base = :canonical_api_base
           AND last_completed_run_id = :checkpoint_owner_run_id
           AND seed_resource_type = :seed_resource_type;
        """,
        canonical_api_base=canonical_api_base,
        checkpoint_owner_run_id=checkpoint_owner_run_id,
        seed_resource_type=checkpoint_type,
    )
    clean_text = monolith_attr("_clean_text")
    return {prefix for checkpoint_row in checkpoint_rows if (prefix := clean_text(checkpoint_row[0]))}


async def _record_partition_checkpoint(
    state: PartitionFetchState,
    source_record: dict[str, Any],
    resource_type: str,
    request_url: str,
    run_id: str | None,
    *,
    pages_fetched: int = 0,
    rows_fetched: int = 0,
) -> None:
    await monolith_override("postal_checkpoint", postal_checkpoint).record_partition(
        monolith_module(),
        state,
        source_record,
        resource_type,
        request_url,
        run_id,
        pages_fetched=pages_fetched,
        rows_fetched=rows_fetched,
    )


async def _flush_partition_checkpoints(state: PartitionFetchState) -> None:
    await monolith_override("postal_checkpoint", postal_checkpoint).flush_partitions(monolith_module(), state)


def _partitioned_resource_start_urls(source: dict[str, Any], resource_type: str, *, page_count: int) -> list[str]:
    start_url = monolith_override("_resource_start_url", _resource_start_url)(
        source,
        resource_type,
        page_count=page_count,
    )
    if not start_url:
        return []
    api_base = monolith_attr("_canonical_base")(source.get("canonical_api_base") or source.get("api_base"))
    url_with_item = monolith_override("_url_with_query_item", _url_with_query_item)
    if api_base == monolith_attr("UHC_PROVIDER_DIRECTORY_BASE"):
        partitions = monolith_override(
            "_uhc_provider_directory_partition_values", _uhc_provider_directory_partition_values
        )(resource_type)
        if not partitions:
            return [start_url]
        return [url_with_item(start_url, key, value) for key, value in partitions]
    if api_base != monolith_attr("SCAN_PROVIDER_DIRECTORY_BASE"):
        return [start_url]
    partitions = monolith_override("_scan_partition_values", _scan_partition_values)(resource_type)
    if not partitions:
        return [start_url]
    return [url_with_item(start_url, key, value) for key, value in partitions]
