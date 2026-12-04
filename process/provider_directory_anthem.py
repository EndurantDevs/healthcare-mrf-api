# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Endpoint-scoped Anthem directory configuration for the shared FHIR importer."""

import hashlib
import os
import re
from urllib.parse import parse_qsl, quote, urlencode, urljoin, urlsplit, urlunsplit

API_BASE = "https://totalview.healthos.elevancehealth.com/resources/unregistered/api/v1/fhir/cms_mandate/mcd"
TOKEN_URL = "https://totalview.healthos.elevancehealth.com/client.oauth2/unregistered/api/v1/token"
DOC_URL = "https://www.anthem.com/content/dam/digital/developers-portal/Anthem-IOProviderDirectoryAndFormulary-API-Documentation.pdf"
SOURCE_ID = "pdfhir_d09f9fa3d4c8e3ecee8c907b"
RESOURCES = (
    "InsurancePlan",
    "PractitionerRole",
    "Practitioner",
    "Organization",
    "Location",
    "HealthcareService",
    "OrganizationAffiliation",
)
PAGE_COUNT_CAPS = dict.fromkeys(RESOURCES, 1000)
SORTED_LAST_ID_KEY = "anthem_sorted_last_id"
PAGE_COUNT_TRANSITION_KEY = "anthem_page_count_transition"
NETWORK_PARTITION_PLAN_KEY = "anthem_network_partition_plan"
BIDIRECTIONAL_PLAN_KEY = "anthem_bidirectional_plan"
MAX_PRACTITIONER_ROLE_DECODED_BODY_BYTES = 64 * 1024 * 1024
NETWORK_PARTITION_CONCURRENCY_ENV = "HLTHPRT_ANTHEM_NETWORK_PARTITION_CONCURRENCY"
DEFAULT_NETWORK_PARTITION_CONCURRENCY = 24
MAX_NETWORK_PARTITION_CONCURRENCY = 64
BIDIRECTIONAL_NETWORK_MIN_EXPECTED_ROWS = 200_000
NETWORK_REFERENCE_EXTENSION_URLS = frozenset(
    {
        "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference",
        "https://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference",
        "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-ParticipatingNetwork-extension",
    }
)
_RESOURCE_ID = re.compile(r"[A-Za-z0-9.-]{1,64}")


def network_partition_concurrency() -> int:
    """Return bounded worker concurrency for Anthem network-partitioned role scans."""
    raw = os.getenv(NETWORK_PARTITION_CONCURRENCY_ENV, "").strip()
    if raw:
        try:
            parsed = int(raw)
        except ValueError:
            parsed = DEFAULT_NETWORK_PARTITION_CONCURRENCY
    else:
        parsed = DEFAULT_NETWORK_PARTITION_CONCURRENCY
    return max(1, min(MAX_NETWORK_PARTITION_CONCURRENCY, parsed))


def request_concurrency(directory, source_records) -> int:
    """Size the verified host pool for concurrent Anthem collection and network workers."""
    has_anthem = any(
        directory._canonical_base(record.get("canonical_api_base") or record.get("api_base")) == API_BASE
        for record in source_records
    )
    return min(100, network_partition_concurrency() + 8) if has_anthem else 1


def is_invalid_token_response(status_code: int | None, payload: object, api_base: str | None) -> bool:
    """Detect Anthem's HTTP 404 invalid_token error emitted when an OAuth token is revoked or expired."""
    return (
        status_code == 404
        and api_base == API_BASE
        and isinstance(payload, dict)
        and str(payload.get("error") or "").strip().lower() == "invalid_token"
    )


def is_transient_waf_block_status(status_code: int | None, *, has_prior_success: bool) -> bool:
    """Treat mid-run Anthem HTTP 403 responses after proven 200 progress as temporary WAF rate limits."""
    return status_code == 403 and has_prior_success


def decoded_body_limit(url: str, wire_limit: int) -> int:
    """Allow dense Anthem PractitionerRole gzip pages up to 64 MiB decoded while keeping wire bounds."""
    try:
        base = urlsplit(API_BASE)
        page = urlsplit(url)
    except ValueError:
        return wire_limit
    if (
        page.scheme == base.scheme
        and page.hostname == base.hostname
        and page.port == base.port
        and page.path == f"{base.path}/PractitionerRole"
    ):
        return max(wire_limit, min(MAX_PRACTITIONER_ROLE_DECODED_BODY_BYTES, wire_limit * 4))
    return wire_limit


def start_url(resource_type: str, page_count: int, endpoint: str | None = None) -> str | None:
    """Unsorted searches can overlap even when following issued continuations."""
    if resource_type not in RESOURCES:
        return None
    if endpoint and urljoin(API_BASE + "/", endpoint) != f"{API_BASE}/{resource_type}":
        raise ValueError("untrusted_anthem_start_url")
    return f"{API_BASE}/{resource_type}?_count={page_count}&_sort=_id"


def _checked_query(
    url: str,
    resource_type: str,
    page_count_cap: int,
    *,
    expected_sort: str = "_id",
    required_extra: dict[str, str] | None = None,
) -> dict[str, str]:
    base = urlsplit(API_BASE)
    extra_by_name = required_extra or {}
    allowed_base_keys = {"_count", "_sort", *extra_by_name}
    try:
        page = urlsplit(url)
        pairs = parse_qsl(page.query, keep_blank_values=True, strict_parsing=True)
        query_by_name = dict(pairs)
        count = query_by_name.get("_count", "")
        offset = query_by_name.get("_offset", "0")
        is_valid = (
            resource_type in RESOURCES
            and not any(ord(character) <= 32 or ord(character) == 127 for character in url)
            and "#" not in url
            and page.scheme == "https"
            and page.hostname == base.hostname
            and page.port in {None, 443}
            and page.username is None
            and page.password is None
            and page.path == f"{base.path}/{resource_type}"
            and len(query_by_name) == len(pairs)
            and set(query_by_name) in (allowed_base_keys, {*allowed_base_keys, "_offset"})
            and query_by_name.get("_sort") == expected_sort
            and all(query_by_name.get(key) == expected for key, expected in extra_by_name.items())
            and count.isascii()
            and count.isdecimal()
            and 1 <= int(count) <= page_count_cap
            and offset.isascii()
            and offset.isdecimal()
            and int(offset) >= 0
        )
    except TypeError, ValueError:
        is_valid = False
    if not is_valid:
        raise ValueError("untrusted_anthem_pagination_link")
    return query_by_name


def _page_query(url: str, resource_type: str, page_count_cap: int) -> dict[str, str]:
    return _checked_query(url, resource_type, page_count_cap)


def halved_page_count_url(
    url: str,
    resource_type: str,
    page_count_cap: int,
    *,
    expected_sort: str = "_id",
    required_extra: dict[str, str] | None = None,
) -> str | None:
    """Return the validated Anthem page URL with `_count` halved, or None when already 1."""
    query_by_name = _checked_query(
        url,
        resource_type,
        page_count_cap,
        expected_sort=expected_sort,
        required_extra=required_extra,
    )
    current_count = int(query_by_name["_count"])
    if current_count <= 1:
        return None
    halved_count = max(1, current_count // 2)
    parts = urlsplit(url)
    updated_pairs = [
        (key, str(halved_count) if key == "_count" else value)
        for key, value in parse_qsl(parts.query, keep_blank_values=True, strict_parsing=True)
    ]
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(updated_pairs), ""))


def _continuation_query(
    current_url: str,
    next_link: str,
    resource_type: str,
    page_count_cap: int,
    *,
    expected_sort: str = "_id",
    required_extra: dict[str, str] | None = None,
) -> tuple[dict[str, str], dict[str, str]]:
    current = _checked_query(
        current_url,
        resource_type,
        page_count_cap,
        expected_sort=expected_sort,
        required_extra=required_extra,
    )
    following = _checked_query(
        next_link,
        resource_type,
        page_count_cap,
        expected_sort=expected_sort,
        required_extra=required_extra,
    )
    if (
        "_offset" not in following
        or following["_count"] != current["_count"]
        or int(following["_offset"]) <= int(current.get("_offset", "0"))
    ):
        raise ValueError("untrusted_anthem_pagination_link")
    return current, following


def _checked_next_url(
    current_url: str,
    next_link: str | None,
    resource_type: str,
    page_count_cap: int,
    page_entry_count: int | None,
    *,
    expected_sort: str = "_id",
    required_extra: dict[str, str] | None = None,
) -> str | None:
    if next_link is None:
        return None
    current, following = _continuation_query(
        current_url,
        next_link,
        resource_type,
        page_count_cap,
        expected_sort=expected_sort,
        required_extra=required_extra,
    )
    if (
        type(page_entry_count) is not int
        or not 1 <= page_entry_count <= int(current["_count"])
        or int(following["_offset"]) - int(current.get("_offset", "0")) != page_entry_count
    ):
        raise ValueError("untrusted_anthem_pagination_link")
    return next_link


def next_url(
    current_url: str,
    next_link: str | None,
    resource_type: str,
    page_count_cap: int,
    page_entry_count: int | None,
) -> str | None:
    """Require the issued row offset to advance by the received count, retaining URL bytes."""
    return _checked_next_url(current_url, next_link, resource_type, page_count_cap, page_entry_count)


def organization_networks_start_url(page_count: int) -> str:
    """Build the sorted Organization?type=ntwk discovery URL."""
    return f"{API_BASE}/Organization?type=ntwk&_count={page_count}&_sort=_id"


def organization_networks_next_url(
    current_url: str,
    next_link: str | None,
    page_count_cap: int,
    page_entry_count: int | None,
) -> str | None:
    """Validate server-issued continuation links for network Organization discovery."""
    return _checked_next_url(
        current_url,
        next_link,
        "Organization",
        page_count_cap,
        page_entry_count,
        required_extra={"type": "ntwk"},
    )


def summary_count_url(
    resource_type: str,
    *,
    network_id: str | None = None,
    network_missing: bool = False,
) -> str:
    """Build an exact _summary=count query for census verification."""
    if resource_type not in RESOURCES:
        raise ValueError("untrusted_anthem_start_url")
    if network_id is not None and network_missing:
        raise ValueError("untrusted_anthem_start_url")
    if network_missing:
        return f"{API_BASE}/{resource_type}?_summary=count&network:missing=true"
    if network_id is not None:
        if type(network_id) is not str or _RESOURCE_ID.fullmatch(network_id) is None:
            raise ValueError("untrusted_anthem_start_url")
        return f"{API_BASE}/{resource_type}?_summary=count&network=Organization/{quote(network_id, safe='')}"
    return f"{API_BASE}/{resource_type}?_summary=count"


def parse_summary_count(payload: dict | None) -> int:
    """Require a non-negative integer Bundle.total from _summary=count."""
    if (
        not isinstance(payload, dict)
        or payload.get("resourceType") != "Bundle"
        or payload.get("type") != "searchset"
        or type(payload.get("total")) is not int
        or payload["total"] < 0
    ):
        raise ValueError("anthem_summary_count_invalid")
    return payload["total"]


def network_start_url(network_id: str, page_count: int, *, descending: bool = False) -> str:
    """Build the ascending or descending sorted network-partitioned PractitionerRole start URL."""
    if type(network_id) is not str or _RESOURCE_ID.fullmatch(network_id) is None:
        raise ValueError("untrusted_anthem_start_url")
    sort_order = "-_id" if descending else "_id"
    return (
        f"{API_BASE}/PractitionerRole?_count={page_count}&_sort={sort_order}"
        f"&network=Organization/{quote(network_id, safe='')}"
    )


def network_next_url(
    current_url: str,
    next_link: str | None,
    network_id: str,
    page_count_cap: int,
    page_entry_count: int | None,
    *,
    descending: bool = False,
) -> str | None:
    """Validate continuation links for a single PractitionerRole network partition."""
    if type(network_id) is not str or _RESOURCE_ID.fullmatch(network_id) is None:
        raise ValueError("untrusted_anthem_pagination_link")
    return _checked_next_url(
        current_url,
        next_link,
        "PractitionerRole",
        page_count_cap,
        page_entry_count,
        expected_sort="-_id" if descending else "_id",
        required_extra={"network": f"Organization/{network_id}"},
    )


def bidirectional_start_url(resource_type: str, page_count: int, *, descending: bool) -> str:
    """Build an ascending or descending sorted start URL for bidirectional scanning."""
    if resource_type not in RESOURCES:
        raise ValueError("untrusted_anthem_start_url")
    sort_order = "-_id" if descending else "_id"
    return f"{API_BASE}/{resource_type}?_count={page_count}&_sort={sort_order}"


def bidirectional_next_url(
    current_url: str,
    next_link: str | None,
    resource_type: str,
    page_count_cap: int,
    page_entry_count: int | None,
    *,
    descending: bool,
) -> str | None:
    """Validate continuation links for ascending or descending sorted scans."""
    return _checked_next_url(
        current_url,
        next_link,
        resource_type,
        page_count_cap,
        page_entry_count,
        expected_sort="-_id" if descending else "_id",
    )


def resume_url(current_url: str, next_link: str | None, resource_type: str, page_count_cap: int) -> str:
    """Recheck a saved cursor whose page step was validated before its atomic checkpoint."""
    if not isinstance(next_link, str) or not next_link:
        raise ValueError("untrusted_anthem_pagination_link")
    _continuation_query(current_url, next_link, resource_type, page_count_cap)
    return next_link


def checkpoint_start_hash(resource_type: str, start: str, checkpoint: dict, completeness: dict) -> str:
    """Keep the original checkpoint identity for the reviewed count-only upgrade."""
    current_hash = hashlib.sha256(start.encode()).hexdigest()
    legacy_hash = hashlib.sha256(start_url("PractitionerRole", 500).encode()).hexdigest()
    if (
        resource_type == "PractitionerRole"
        and start == start_url(resource_type, 1000)
        and checkpoint.get("start_url_hash") == legacy_hash
        and checkpoint.get("state") == "active"
        and int(checkpoint.get("rows_processed") or 0) > 0
    ):
        query = _page_query(checkpoint.get("next_url"), resource_type, 1000)
        if query["_count"] == "1000" and not completeness.get(PAGE_COUNT_TRANSITION_KEY):
            raise ValueError("anthem_page_count_transition_invalid")
        return legacy_hash
    return current_hash


def _validate_count_transition(proof: dict, saved: dict, rows: int, boundary: str | None) -> None:
    if not (
        type(proof) is dict
        and set(proof) == {"from", "to", "issued_offset", "issued_cursor_sha256", "sorted_last_id"}
        and type(proof["from"]) is int
        and proof["from"] == 500
        and type(proof["to"]) is int
        and proof["to"] == 1000
        and type(proof["issued_offset"]) is int
        and 0 < proof["issued_offset"] < rows
        and type(proof["issued_cursor_sha256"]) is str
        and re.fullmatch(r"[0-9a-f]{64}", proof["issued_cursor_sha256"])
        and type(proof["sorted_last_id"]) is str
        and _RESOURCE_ID.fullmatch(proof["sorted_last_id"])
        and boundary is not None
        and proof["sorted_last_id"] < boundary
        and saved["_count"] == "1000"
        and int(saved.get("_offset", "0")) == rows
    ):
        raise ValueError("anthem_page_count_transition_invalid")


def prepare_resume(start: str, saved_url: str, resource_type: str, cap: int, rows_processed: int, completeness: dict):
    """Keep issued role page sizes and validate previously committed count transitions."""
    proof_by_field = dict(completeness)
    transition = proof_by_field.get(PAGE_COUNT_TRANSITION_KEY)
    if resource_type != "PractitionerRole" or start != start_url(resource_type, 1000):
        if transition is not None:
            raise ValueError("anthem_page_count_transition_invalid")
        return resume_url(start, saved_url, resource_type, cap), proof_by_field
    saved = _page_query(saved_url, resource_type, cap)
    boundary = resume_boundary(rows_processed, completeness)
    if transition is not None:
        _validate_count_transition(transition, saved, rows_processed, boundary)
        return resume_url(start, saved_url, resource_type, cap), proof_by_field
    if saved["_count"] != "500":
        return resume_url(start, saved_url, resource_type, cap), proof_by_field
    resume_url(start_url(resource_type, 500), saved_url, resource_type, cap)
    if rows_processed <= 0 or int(saved["_offset"]) != rows_processed or boundary is None:
        raise ValueError("anthem_page_count_transition_invalid")
    return saved_url, proof_by_field


def _is_valid_network_desc_arm(
    arm: object,
    network_id: str,
    page_count_cap: int,
    *,
    parent_state: str,
    asc_last_id: str | None,
    met: object,
) -> bool:
    if arm is None:
        return met is None or met is False
    if not isinstance(arm, dict) or type(met) is not bool:
        return False
    state, offset, page_total, row_total = arm.get("s"), arm.get("o"), arm.get("p"), arm.get("r")
    last_id, next_cursor = arm.get("l"), arm.get("u")
    if (
        type(state) is not str
        or state not in {"a", "c"}
        or type(offset) is not int
        or offset < 0
        or type(page_total) is not int
        or page_total < 0
        or type(row_total) is not int
        or row_total < 0
        or (last_id is not None and (type(last_id) is not str or _RESOURCE_ID.fullmatch(last_id) is None))
        or (row_total > 0 and last_id is None)
        or (state == "c" and next_cursor is not None)
        or (parent_state == "c" and (state != "c" or next_cursor is not None))
        or (met and (parent_state != "c" or state != "c" or next_cursor is not None))
        or (not met and asc_last_id is not None and last_id is not None and asc_last_id >= last_id)
    ):
        return False
    if next_cursor is not None:
        try:
            _checked_query(
                next_cursor,
                "PractitionerRole",
                page_count_cap,
                expected_sort="-_id",
                required_extra={"network": f"Organization/{network_id}"},
            )
        except ValueError:
            return False
    return True


def _is_valid_network_partition_entry(entry: object, page_count_cap: int) -> bool:
    if not isinstance(entry, dict):
        return False
    network_id = entry.get("n")
    state = entry.get("s")
    expected_count = entry.get("e")
    offset = entry.get("o")
    page_total = entry.get("p")
    row_total = entry.get("r")
    last_id = entry.get("l")
    next_cursor = entry.get("u")
    reset_count = entry.get("x", 0)
    if (
        type(network_id) is not str
        or _RESOURCE_ID.fullmatch(network_id) is None
        or state not in {"a", "c"}
        or type(expected_count) is not int
        or expected_count < 0
        or type(offset) is not int
        or offset < 0
        or type(page_total) is not int
        or page_total < 0
        or type(row_total) is not int
        or row_total < 0
        or type(reset_count) is not int
        or reset_count < 0
        or (last_id is not None and (type(last_id) is not str or _RESOURCE_ID.fullmatch(last_id) is None))
        or (row_total > 0 and last_id is None)
        or (state == "c" and next_cursor is not None)
    ):
        return False
    if next_cursor is not None:
        try:
            _checked_query(
                next_cursor,
                "PractitionerRole",
                page_count_cap,
                required_extra={"network": f"Organization/{network_id}"},
            )
        except ValueError:
            return False
    return _is_valid_network_desc_arm(
        entry.get("d"),
        network_id,
        page_count_cap,
        parent_state=state,
        asc_last_id=last_id,
        met=entry.get("m"),
    )


def validate_network_partition_plan(plan: object, page_count_cap: int) -> dict:
    """Validate a persisted Anthem PractitionerRole network partition plan."""
    if not isinstance(plan, dict) or plan.get("version") != 1:
        raise ValueError("anthem_network_partition_checkpoint_invalid")
    page_count = plan.get("page_count")
    partitions = plan.get("partitions")
    global_pre = plan.get("global_pre")
    global_post = plan.get("global_post")
    if (
        type(page_count) is not int
        or not 1 <= page_count <= page_count_cap
        or type(global_pre) is not int
        or global_pre < 0
        or type(global_post) is not int
        or global_post < 0
        or not isinstance(partitions, list)
        or not partitions
    ):
        raise ValueError("anthem_network_partition_checkpoint_invalid")
    seen_networks: set[str] = set()
    for entry in partitions:
        if not _is_valid_network_partition_entry(entry, page_count_cap) or entry["n"] in seen_networks:
            raise ValueError("anthem_network_partition_checkpoint_invalid")
        seen_networks.add(entry["n"])
    return plan


def _is_valid_bidirectional_arm(arm: object, resource_type: str, page_count_cap: int, *, descending: bool) -> bool:
    if not isinstance(arm, dict):
        return False
    state = arm.get("s")
    offset = arm.get("o")
    page_total = arm.get("p")
    row_total = arm.get("r")
    last_id = arm.get("l")
    next_cursor = arm.get("u")
    if (
        state not in {"a", "c"}
        or type(offset) is not int
        or offset < 0
        or type(page_total) is not int
        or page_total < 0
        or type(row_total) is not int
        or row_total < 0
        or (last_id is not None and (type(last_id) is not str or _RESOURCE_ID.fullmatch(last_id) is None))
        or (row_total > 0 and last_id is None)
        or (state == "c" and next_cursor is not None)
    ):
        return False
    if next_cursor is not None:
        try:
            _checked_query(
                next_cursor,
                resource_type,
                page_count_cap,
                expected_sort="-_id" if descending else "_id",
            )
        except ValueError:
            return False
    return True


def validate_bidirectional_plan(plan: object, resource_type: str, page_count_cap: int) -> dict:
    """Validate a persisted Anthem bidirectional scan plan."""
    if not isinstance(plan, dict) or plan.get("version") != 1:
        raise ValueError("anthem_bidirectional_checkpoint_invalid")
    page_count = plan.get("page_count")
    total_pre = plan.get("total_pre")
    met = plan.get("met")
    if (
        type(page_count) is not int
        or not 1 <= page_count <= page_count_cap
        or (total_pre is not None and (type(total_pre) is not int or total_pre < 0))
        or type(met) is not bool
        or not _is_valid_bidirectional_arm(plan.get("asc"), resource_type, page_count_cap, descending=False)
        or not _is_valid_bidirectional_arm(plan.get("desc"), resource_type, page_count_cap, descending=True)
    ):
        raise ValueError("anthem_bidirectional_checkpoint_invalid")
    asc_last = plan["asc"]["l"]
    desc_last = plan["desc"]["l"]
    if not met and asc_last is not None and desc_last is not None and asc_last >= desc_last:
        raise ValueError("anthem_bidirectional_checkpoint_invalid")
    return plan


def uses_network_partition_plan(resource_type: str, resume) -> bool:
    """Use network partitioning for fresh PractitionerRole runs or resumed partition checkpoints."""
    if resource_type != "PractitionerRole":
        return False
    if resume is None:
        return True
    completeness = resume.completeness or {}
    if NETWORK_PARTITION_PLAN_KEY in completeness:
        return True
    return resume.rows_processed == 0 and SORTED_LAST_ID_KEY not in completeness and not resume.complete


def uses_bidirectional_plan(resource_type: str, resume) -> bool:
    """Use bidirectional sorted scanning for fresh Location runs or resumed bidirectional checkpoints."""
    if resource_type != "Location":
        return False
    if resume is None:
        return True
    completeness = resume.completeness or {}
    if BIDIRECTIONAL_PLAN_KEY in completeness:
        return True
    return resume.rows_processed == 0 and SORTED_LAST_ID_KEY not in completeness and not resume.complete


def prepare_acquisition(start: str, resource_type: str, cap: int, resume):
    """Prepare the trusted request and proof without changing the committed cursor."""
    rows = resume.rows_processed if resume else 0
    completeness = resume.completeness if resume else {}
    if resource_type == "PractitionerRole" and NETWORK_PARTITION_PLAN_KEY in completeness:
        validate_network_partition_plan(completeness[NETWORK_PARTITION_PLAN_KEY], cap)
        return None, None, dict(completeness)
    if resource_type == "Location" and BIDIRECTIONAL_PLAN_KEY in completeness:
        validate_bidirectional_plan(completeness[BIDIRECTIONAL_PLAN_KEY], resource_type, cap)
        return None, None, dict(completeness)
    boundary = resume_boundary(rows, completeness)
    if resume and rows and not resume.complete:
        url, completeness = prepare_resume(start, resume.next_url, resource_type, cap, rows, completeness)
        return boundary, url, completeness
    return boundary, None, dict(completeness)


def next_link(payload: dict) -> str | None:
    """Preserve one issued next URL; refuse malformed links instead of ending the scan."""
    links = payload.get("link", [])
    if not isinstance(links, list) or any(not isinstance(link, dict) for link in links):
        raise ValueError("untrusted_anthem_pagination_link")
    values = [link.get("url") for link in links if link.get("relation") == "next"]
    if len(values) > 1 or (values and (type(values[0]) is not str or not values[0])):
        raise ValueError("untrusted_anthem_pagination_link")
    return values[0] if values else None


def resume_boundary(rows_processed: int, completeness: dict) -> str | None:
    """Require the durable sorted-ID boundary whenever a resumed scan has retained rows."""
    previous_id = completeness.get(SORTED_LAST_ID_KEY)
    if (rows_processed and previous_id is None) or (
        previous_id is not None and (type(previous_id) is not str or _RESOURCE_ID.fullmatch(previous_id) is None)
    ):
        raise ValueError("anthem_sorted_id_checkpoint_invalid")
    return previous_id


def _has_matching_network_extension(resource: dict, network_id: str) -> bool:
    expected = f"Organization/{network_id}"
    expected_absolute = f"{API_BASE}/{expected}"
    extensions = resource.get("extension")
    if not isinstance(extensions, list):
        return False
    for ext in extensions:
        if not isinstance(ext, dict):
            continue
        url = ext.get("url")
        if url not in NETWORK_REFERENCE_EXTENSION_URLS:
            continue
        ref = (
            (ext.get("valueReference") or {}).get("reference") if isinstance(ext.get("valueReference"), dict) else None
        )
        if isinstance(ref, str) and ref in {expected, expected_absolute}:
            return True
    return False


def bidirectional_page_boundary(
    bundle: dict,
    resource_type: str,
    previous_id: str | None,
    page_count_cap: int,
    *,
    descending: bool = False,
) -> str | None:
    """Refuse unsorted, repeated or malformed identities in ascending or descending order."""
    entries = bundle.get("entry", [])
    if (
        bundle.get("resourceType") != "Bundle"
        or bundle.get("type") != "searchset"
        or not isinstance(entries, list)
        or len(entries) > page_count_cap
    ):
        raise ValueError("anthem_sorted_id_page_invalid")
    for entry in entries:
        resource = entry.get("resource") if isinstance(entry, dict) else None
        resource_id = resource.get("id") if isinstance(resource, dict) else None
        is_out_of_order = previous_id is not None and (
            resource_id >= previous_id if descending else resource_id <= previous_id
        )
        if (
            not isinstance(resource, dict)
            or resource.get("resourceType") != resource_type
            or type(resource_id) is not str
            or _RESOURCE_ID.fullmatch(resource_id) is None
            or is_out_of_order
        ):
            raise ValueError("anthem_sorted_id_page_invalid")
        previous_id = resource_id
    return previous_id


def page_boundary(bundle: dict, resource_type: str, previous_id: str | None, page_count_cap: int) -> str | None:
    """Refuse unsorted, repeated or malformed identities before staging the page."""
    return bidirectional_page_boundary(bundle, resource_type, previous_id, page_count_cap, descending=False)


def validate_page(
    bundle: dict,
    current_url: str,
    resource_type: str,
    previous_id: str | None,
    page_count_cap: int,
) -> str | None:
    """Validate sorted IDs and trusted next-link continuation for one Anthem page."""
    next_boundary = page_boundary(bundle, resource_type, previous_id, page_count_cap)
    next_url(current_url, next_link(bundle), resource_type, page_count_cap, len(bundle.get("entry", [])))
    return next_boundary


def probe_start_refusal(resource_type: str, error_message: str) -> dict:
    """Return a probe refusal dict when an Anthem start URL fails trust validation."""
    return {
        "status": "resource_error",
        "http_status": None,
        "response_time_ms": 0,
        "url": None,
        "resource_type": resource_type,
        "error": error_message,
        "search_bundle_valid": False,
    }


def prepare_source_acquisition(
    directory,
    source_record: dict,
    checkpoint_start_url: str,
    resource_type: str,
    resume_state,
    *,
    is_anthem_source: bool,
    existing_error: str | None,
):
    """Prepare Anthem acquisition state or capture validation errors without altering non-Anthem sources."""
    if not is_anthem_source:
        return None, None, {}, existing_error
    try:
        previous_id, resume_cursor, proof_by_field = prepare_acquisition(
            checkpoint_start_url,
            resource_type,
            directory._source_resource_page_count(source_record, resource_type, directory._max_page_count()),
            resume_state,
        )
        return previous_id, resume_cursor, proof_by_field, existing_error
    except ValueError as exc:
        return None, None, {}, str(exc)


def start_refusal_result(directory, source_record: dict, resource_type: str, model, page_count: int):
    """Return a refusal result when an Anthem start URL fails trust validation."""
    if directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) != API_BASE:
        return None
    try:
        directory._resource_start_url(source_record, resource_type, page_count=page_count)
    except ValueError as exc:
        if str(exc) != "untrusted_anthem_start_url":
            raise
        return directory.ResourceFetchResult(
            model=model,
            rows=[],
            rows_fetched=0,
            rows_written=0,
            pages_fetched=0,
            complete=False,
            row_limit_reached=False,
            page_limit_reached=False,
            hard_page_limit_reached=False,
            next_url_remaining=True,
            error=str(exc),
            fetch_mode="source_start_refused",
        )
    return None


def network_page_boundary(
    bundle: dict,
    network_id: str,
    previous_id: str | None,
    page_count_cap: int,
    *,
    descending: bool = False,
) -> str | None:
    """Validate sorted PractitionerRole IDs and verify every entry belongs to the requested network."""
    boundary = bidirectional_page_boundary(
        bundle, "PractitionerRole", previous_id, page_count_cap, descending=descending
    )
    for entry in bundle.get("entry", []):
        if not _has_matching_network_extension(entry["resource"], network_id):
            raise ValueError("anthem_network_partition_entry_mismatch")
    return boundary


def seed_rows() -> list[dict]:
    """Keep the registered endpoint separate from affiliate and historical routes."""
    return [
        {
            "id": "anthem-provider-directory",
            "org_name": "Anthem / Elevance Health",
            "plan_name": None,
            "api_base": API_BASE,
            "auth_type": "OAuth2 Client Credentials",
            "requires_registration": True,
            "requires_api_key": False,
            "last_validated_status": "auth_required",
            "fhir_version": "4.0.1",
            "source": "anthem-provider-directory",
            "source_url": DOC_URL,
            "metadata_json": {
                "provider_directory_confirmed_base": API_BASE,
                "provider_directory_confirmed_doc_url": DOC_URL,
                "provider_directory_confirmed_metadata_url": f"{API_BASE}/metadata",
                "provider_directory_confirmed_token_url": TOKEN_URL,
                "provider_directory_supported_resources": list(RESOURCES),
                "provider_directory_fully_enumerable_resources": list(RESOURCES),
                "provider_directory_expected_nonempty_resources": list(RESOURCES),
                "provider_directory_resource_page_count_caps": dict(PAGE_COUNT_CAPS),
                "provider_directory_resource_scan_concurrency": 8,
                "provider_directory_bulk_export_eligible": False,
                "provider_directory_coverage_mode": "carrier_directory",
                "provider_directory_directory_scope": "endpoint",
                "provider_directory_plan_provenance_neutralized": True,
                "provider_directory_acquisition_enabled": True,
            },
        }
    ]
