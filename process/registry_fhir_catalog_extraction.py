# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded catalog facts from pinned FHIR rows; no identity or approval writes."""

from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass
from urllib.parse import urlsplit

from process.provider_directory_humana import API_BASE as _HUMANA_API_BASE
from process.provider_directory_humana import LEGACY_BASE as _HUMANA_LEGACY_BASE

_EQUIVALENT_REFERENCE_SOURCE_URIS = {
    _HUMANA_API_BASE.rstrip("/") + "/": (_HUMANA_LEGACY_BASE.rstrip("/") + "/",),
}

MAX_ROWS = 1000
MAX_BYTES = 32 * 1024 * 1024
MAX_EDGES = 10_000
DEFAULT_BYTES = 8 * 1024 * 1024
RESOURCE_TYPES = ("InsurancePlan", "Organization", "OrganizationAffiliation", "PractitionerRole")
PROFILES = ("raw_fhir", "published_normalized", "retained_normalized")
_FHIR_ID = re.compile(r"[A-Za-z0-9.-]{1,64}\Z")
# Source rows keep publisher ids up to their 256-character column; some exceed 64 chars or use non-FHIR ASCII chars.
SOURCE_RESOURCE_ID = re.compile(r"(?=.*\S)[\x20-\x2e\x30-\x7e]{1,256}\Z")


def is_source_resource_id(resource_id):
    """Validate stored witness row ids as 1..256 bytes of non-blank printable ASCII excluding '/'."""
    return (
        type(resource_id) is str
        and 1 <= len(resource_id) <= 256
        and bool(resource_id.strip())
        and all(32 <= ord(character) <= 126 and character != "/" for character in resource_id)
    )


def is_source_resource_id_for_kind(resource_type, resource_id):
    """Validate stored witness row ids as 1..256 bytes of non-blank printable ASCII excluding '/'."""
    del resource_type
    return is_source_resource_id(resource_id)


_CONTROL_CHARS = re.compile(r"[\x00-\x1f\x7f]+")
_NETWORK_EXTENSIONS = {
    "http://hl7.org/fhir/us/davinci-pdex-plan-net/structuredefinition/network-reference",
    "https://hl7.org/fhir/us/davinci-pdex-plan-net/structuredefinition/network-reference",
    "http://hl7.org/fhir/us/davinci-pdex-plan-net/structuredefinition/plannet-participatingnetwork-extension",
}


class FHIRCatalogExtractionError(ValueError):
    """Refuse the complete batch or page without truncating source facts."""


@dataclass(frozen=True)
class FHIRCatalogOrganization:
    resource_id: str
    name: str | None
    aliases: tuple[str, ...]
    declared_network: bool
    status: str
    identifiers: tuple[dict, ...]
    source_hash: str
    part_of_ref: str | None = None


@dataclass(frozen=True)
class FHIRCatalogReferenceEdge:
    owner_resource_type: str
    owner_resource_id: str
    scope_path: str
    network_ref: str | None
    network_resource_id: str | None
    resolution_reason: str | None
    plan_resource_id: str | None
    plan_name: str | None
    plan_aliases: tuple[str, ...]
    plan_identifiers: tuple[dict, ...]
    owner_ref: str | None
    administrator_ref: str | None
    valid_from: str | None
    valid_to: str | None
    status: str | None
    scope_identifiers: tuple[dict, ...]
    scope_type_codes: tuple[dict, ...]
    benefits: tuple[dict, ...]
    geography: tuple[str | None, ...]
    source_hash: str


@dataclass(frozen=True)
class FHIRCatalogPlanTierEdge(FHIRCatalogReferenceEdge):
    plan_scope: dict
    plan_tier: dict | None


def catalog_reference_edge(document):
    """Decode typed edges without changing the original Organization wire format."""
    arrays = ("plan_aliases", "plan_identifiers", "scope_identifiers", "scope_type_codes", "benefits", "geography")
    kind = FHIRCatalogPlanTierEdge if "plan_scope" in document else FHIRCatalogReferenceEdge
    return kind(**{**document, **{field: tuple(document[field]) for field in arrays}})


@dataclass(frozen=True)
class FHIRCatalogBatch:
    organizations: tuple[FHIRCatalogOrganization, ...]
    edges: tuple[FHIRCatalogReferenceEdge, ...]
    source_rows: int
    output_bytes: int


def _fail(reason="invalid"):
    raise FHIRCatalogExtractionError("registry_fhir_catalog_" + reason)


def fhir_catalog_json_bytes(value):
    """Encode deterministic UTF-8 JSON and reject unsupported or nonfinite values."""
    try:
        return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()
    except TypeError, ValueError, UnicodeError, RecursionError:
        _fail()


_json_bytes = fhir_catalog_json_bytes


def _bound(value, maximum):
    if type(value) is not int or not 1 <= value <= maximum:
        _fail("bounds_invalid")
    return value


def fhir_catalog_text(value, maximum, *, strip=True):
    """Validate optional bounded UTF-8 text, applying trimming only when requested."""
    if value is None:
        return None
    if type(value) is not str:
        _fail()
    if strip:
        value = value.strip()
    try:
        encoded = value.encode()
    except UnicodeError:
        _fail()
    if len(encoded) > maximum or any(ord(character) < 32 or ord(character) == 127 for character in value):
        _fail()
    return value or None


_text = fhir_catalog_text


def _display_name(value, maximum):
    if value is None:
        return None
    if type(value) is not str:
        _fail()
    try:
        value.encode()
    except UnicodeError:
        _fail()
    # Replace ASCII control runs and bound overlong optional display names on a UTF-8 boundary so dirty
    # or verbose publisher text fits varchar(512) storage without aborting catalog extraction.
    cleaned = _CONTROL_CHARS.sub(" ", value).strip()
    encoded = cleaned.encode()
    if len(encoded) > maximum:
        cleaned = encoded[:maximum].decode("utf-8", "ignore").rstrip()
    return _text(cleaned, maximum)


def _items(value):
    if value is None:
        return ()
    if type(value) is not list:
        _fail()
    return value


def _documents(value):
    documents = _items(value)
    if any(type(document) is not dict for document in documents):
        _fail()
    return tuple(documents)


def _aliases(value):
    values = _items(value)
    if len(values) > 100:
        _fail()
    aliases = []
    for value in values:
        try:
            alias = _text(value, 512)
        except FHIRCatalogExtractionError:
            # Optional display text must not invalidate the source observation.
            continue
        if alias is not None:
            aliases.append(alias)
    return tuple(dict.fromkeys(aliases))


def _reference_text(value, is_normalized):
    if is_normalized:
        return _text(value, 2048, strip=False)
    if value is None:
        return None
    if type(value) is not dict:
        _fail()
    return _text(value.get("reference"), 2048, strip=False)


def _reference_values(reference_values, is_normalized):
    if not is_normalized and type(reference_values) is dict:
        reference_values = [reference_values]
    return tuple(_reference_text(reference, is_normalized) for reference in _items(reference_values))


def fhir_source_uri(source_uri):
    """Validate an optional HTTP endpoint and normalize its trailing slash."""
    if source_uri is None:
        return None
    source_uri = _text(source_uri, 2048, strip=False)
    if source_uri is None:
        _fail()
    try:
        parsed = urlsplit(source_uri)
    except ValueError:
        _fail()
    if parsed.scheme not in {"http", "https"} or not parsed.netloc or parsed.query or parsed.fragment:
        _fail()
    if parsed.username is not None or parsed.password is not None or source_uri.strip() != source_uri:
        _fail()
    return source_uri.rstrip("/") + "/"


_source_uri = fhir_source_uri


def fhir_equivalent_reference_source_uris(source_uri):
    """Return paired retired reference prefixes accepted alongside a canonical source URI."""
    normalized = fhir_source_uri(source_uri)
    if normalized is None:
        return ()
    return _EQUIVALENT_REFERENCE_SOURCE_URIS.get(normalized, ())


def fhir_reference_source_uris(source_uri):
    """Return the canonical source URI followed by any paired retired reference prefixes."""
    normalized = fhir_source_uri(source_uri)
    if normalized is None:
        return ()
    return (normalized, *_EQUIVALENT_REFERENCE_SOURCE_URIS.get(normalized, ()))


def fhir_network_reference_target(reference, source_uri):
    """Resolve a local Organization reference or return its explicit unresolved reason."""
    if reference is None:
        return None, "reference_missing"
    local = reference
    if source_uri is not None:
        if reference.startswith(source_uri):
            local = reference[len(source_uri) :]
        else:
            for legacy_prefix in _EQUIVALENT_REFERENCE_SOURCE_URIS.get(source_uri, ()):
                if reference.startswith(legacy_prefix):
                    local = reference[len(legacy_prefix) :]
                    break
    if local.startswith("Organization/") and _FHIR_ID.fullmatch(local[len("Organization/") :]):
        return local[len("Organization/") :], None
    return None, "reference_outside_source" if "://" in reference else "reference_invalid"


_network_target = fhir_network_reference_target


def _has_valid_row_identity(row, profile):
    if type(row) is not dict or set(row) != {"resource_type", "resource_id", "payload_hash", "payload_json"}:
        return False
    resource_type, resource_id = row["resource_type"], row["resource_id"]
    if type(row["payload_hash"]) is not str or re.fullmatch(r"[0-9a-f]{64}", row["payload_hash"]) is None:
        return False
    payload = row["payload_json"]
    if type(payload) is not dict:
        return False
    if profile == "raw_fhir":
        return (payload.get("resourceType"), payload.get("id")) == (resource_type, resource_id)
    return payload.get("resource_id", resource_id) == resource_id


def is_non_fhir_insurance_plan_row(row, profile):
    """Return True for an intact InsurancePlan row whose upstream id breaks strict FHIR R4 id syntax."""
    if profile not in PROFILES or not _has_valid_row_identity(row, profile):
        return False
    if row["resource_type"] != "InsurancePlan":
        return False
    resource_id = row["resource_id"]
    if type(resource_id) is not str or not resource_id.strip() or _FHIR_ID.fullmatch(resource_id) is not None:
        return False
    try:
        return _text(resource_id, 256, strip=False) == resource_id
    except FHIRCatalogExtractionError:
        return False


def _is_declared_network(payload, is_normalized):
    codes = list(_items(payload.get("type_codes" if is_normalized else "type")))
    if is_normalized:
        codes = [{"code": _text(code, 128)} if type(code) is str else code for code in codes]
    codes = _documents(codes)
    return any(
        concept.get("text") == "ntwk"
        or (is_normalized and concept.get("code") == "ntwk")
        or (not is_normalized and any(coding.get("code") == "ntwk" for coding in _documents(concept.get("coding"))))
        for concept in codes
    )


def is_non_fhir_organization_row(row, profile):
    """Return True for an intact non-network Organization whose upstream id breaks strict FHIR R4 id syntax."""
    if profile not in PROFILES or not _has_valid_row_identity(row, profile):
        return False
    if row["resource_type"] != "Organization":
        return False
    resource_id = row["resource_id"]
    if type(resource_id) is not str or _FHIR_ID.fullmatch(resource_id) is not None:
        return False
    if not is_source_resource_id(resource_id):
        return False
    payload = row["payload_json"]
    active = payload.get("active")
    if active is not None and type(active) is not bool:
        return False
    try:
        return not _is_declared_network(payload, profile != "raw_fhir")
    except FHIRCatalogExtractionError:
        return False


def _resource(row, profile):
    if type(row) is not dict or set(row) != {"resource_type", "resource_id", "payload_hash", "payload_json"}:
        _fail()
    resource_type, resource_id = row["resource_type"], row["resource_id"]
    if resource_type not in RESOURCE_TYPES or type(resource_id) is not str or not _FHIR_ID.fullmatch(resource_id):
        _fail()
    if not _has_valid_row_identity(row, profile):
        _fail()
    return resource_type, resource_id, row["payload_json"]


def _organization(row, payload, is_normalized):
    is_declared = _is_declared_network(payload, is_normalized)
    active = payload.get("active")
    if active is not None and type(active) is not bool:
        _fail()
    return FHIRCatalogOrganization(
        resource_id=row["resource_id"],
        name=_display_name(payload.get("name"), 512),
        aliases=_aliases(payload.get("aliases" if is_normalized else "alias")),
        declared_network=is_declared,
        status="active" if active is True else "inactive" if active is False else "unknown",
        identifiers=_documents(payload.get("identifiers" if is_normalized else "identifier")),
        source_hash=row["payload_hash"],
        part_of_ref=_reference_text(payload.get("part_of_ref" if is_normalized else "partOf"), is_normalized),
    )


def _edge_context(row, payload, is_normalized):
    is_plan = row["resource_type"] == "InsurancePlan"
    period = payload.get("period") if not is_normalized else None
    if period is not None and type(period) is not dict:
        _fail()
    return {
        "owner_resource_type": row["resource_type"],
        "owner_resource_id": row["resource_id"],
        "plan_resource_id": row["resource_id"] if is_plan else None,
        "plan_name": _display_name(payload.get("name"), 512) if is_plan else None,
        "plan_aliases": _aliases(payload.get("aliases" if is_normalized else "alias")) if is_plan else (),
        "plan_identifiers": _documents(payload.get("product_identifiers" if is_normalized else "identifier"))
        if is_plan
        else (),
        "owner_ref": _reference_text(payload.get("owned_by_ref" if is_normalized else "ownedBy"), is_normalized)
        if is_plan
        else None,
        "administrator_ref": _reference_text(
            payload.get("administered_by_ref" if is_normalized else "administeredBy"), is_normalized
        )
        if is_plan
        else None,
        "valid_from": _text(payload.get("period_start") if is_normalized else (period or {}).get("start"), 64),
        "valid_to": _text(payload.get("period_end") if is_normalized else (period or {}).get("end"), 64),
        "status": _text(payload.get("status"), 64) if is_plan else None,
        "source_hash": row["payload_hash"],
    }


def _edge_scopes(payload, resource_type, is_normalized):
    if is_normalized:
        yield "/normalized_aggregate", payload, payload.get("network_refs")
    else:
        yield "/network", payload, payload.get("network")
    if resource_type == "InsurancePlan":
        fields = (
            (("plan_backbones", "plan"), ("coverage", "coverage"))
            if is_normalized
            else (("plan", "plan"), ("coverage", "coverage"))
        )
        for field, path in fields:
            for index, scope in enumerate(_documents(payload.get(field))):
                yield f"/{path}/{index}/network", scope, scope.get("network_refs" if is_normalized else "network")
    elif not is_normalized:
        for index, extension in enumerate(_documents(payload.get("extension"))):
            url = extension.get("url")
            if type(url) is str and url.split("|", 1)[0].rstrip("/").lower() in _NETWORK_EXTENSIONS:
                yield f"/extension/{index}/valueReference", {}, [extension.get("valueReference")]


def _scope_metadata(payload, scope, is_normalized):
    geography_field = "coverage_area_refs" if is_normalized else "coverageArea"
    geography = scope.get(geography_field, payload.get(geography_field))
    return {
        "scope_identifiers": _documents(scope.get("identifiers" if is_normalized else "identifier")),
        "scope_type_codes": _documents(scope.get("type_codes" if is_normalized else "type"))
        if type(scope.get("type_codes" if is_normalized else "type")) is not dict
        else (scope["type_codes" if is_normalized else "type"],),
        "benefits": _documents(scope.get("benefits" if is_normalized else "benefit")),
        "geography": _reference_values(geography, is_normalized),
    }


def _plan_tier_edges(source_row, resource_payload, context):
    """Add exact Plan declarations and role evidence without replacing ordinary references."""
    from process.registry_fhir_plan_tier import validate_plan_scope

    if source_row["resource_type"] == "InsurancePlan":
        details = resource_payload.get("plan_json")
        if (
            type(details) is dict
            and details.get("canonical_contract_id") == "healthporta.uhc.provider-directory-canonical.v2"
        ):
            scope = details.get("plan_key")
            plan = validate_plan_scope(scope)
            if source_row["resource_id"] != "uhcplan-" + plan.plan_key_id[:48]:
                _fail()
            yield FHIRCatalogPlanTierEdge(
                **context,
                **_scope_metadata(resource_payload, resource_payload, True),
                scope_path="/plan_tier",
                network_ref=None,
                network_resource_id=None,
                resolution_reason="reference_missing",
                plan_scope=scope,
                plan_tier=None,
            )
            from process.registry_fhir_plan_tier import KIND, validate_plan_tier
            from process.uhc_provider_file_semantic_identity import network_key_for_plan

            tiers = details.get("network_tiers", [])
            if type(tiers) is not list or any(type(tier) is not str for tier in tiers):
                _fail()
            for tier in sorted(set(tiers)):
                key = network_key_for_plan(plan, network_tier=tier)
                typed = validate_plan_tier(
                    dict(
                        kind=KIND,
                        plan_scope=scope,
                        network_tier=tier,
                        network_key_id=key.network_key_id,
                        plan_resource_id=source_row["resource_id"],
                    )
                )
                yield FHIRCatalogPlanTierEdge(
                    **context,
                    **_scope_metadata(resource_payload, resource_payload, True),
                    scope_path="/plan_tier/" + key.network_key_id,
                    network_ref=None,
                    network_resource_id=None,
                    resolution_reason=None,
                    plan_scope=scope,
                    plan_tier=typed,
                )
    elif source_row["resource_type"] in {"PractitionerRole", "OrganizationAffiliation"}:
        yield from _role_plan_tier_edges(resource_payload, context)


def _role_plan_tier_edges(resource_payload, context):
    from process.registry_fhir_plan_tier import role_plan_tier

    tier = role_plan_tier(resource_payload)
    if tier is not None:
        yield FHIRCatalogPlanTierEdge(
            **{**context, "plan_resource_id": tier["plan_resource_id"]},
            **_scope_metadata(resource_payload, resource_payload, True),
            scope_path="/plan_tier",
            network_ref=None,
            network_resource_id=None,
            resolution_reason=None,
            plan_scope=tier["plan_scope"],
            plan_tier=tier,
        )


def _resource_edges(source_row, resource_payload, is_normalized, source_uri, plan_tiers=False):
    context = _edge_context(source_row, resource_payload, is_normalized)
    has_typed_plan = False
    if plan_tiers and is_normalized:
        has_typed_plan = (
            source_row["resource_type"] == "InsurancePlan"
            and isinstance(resource_payload.get("plan_json"), dict)
            and resource_payload["plan_json"].get("canonical_contract_id")
            == "healthporta.uhc.provider-directory-canonical.v2"
        )
        yield from _plan_tier_edges(source_row, resource_payload, context)
    for path, scope, references in _edge_scopes(resource_payload, source_row["resource_type"], is_normalized):
        metadata = _scope_metadata(resource_payload, scope, is_normalized)
        network_references = _reference_values(references, is_normalized)
        if not network_references and source_row["resource_type"] == "InsurancePlan" and not has_typed_plan:
            network_references = (None,)
        for index, reference in enumerate(network_references):
            network_resource_id, reason = _network_target(reference, source_uri)
            yield FHIRCatalogReferenceEdge(
                **context,
                **metadata,
                scope_path=f"{path}/{index}",
                network_ref=reference,
                network_resource_id=network_resource_id,
                resolution_reason=reason,
            )


_EMPTY_OUTPUT_BYTES = len(b'{"organizations":[],"edges":[]}')


def _extraction_input(resource_rows, profile, source_uri, max_rows, max_input_bytes, max_output_bytes):
    if profile not in PROFILES or type(resource_rows) not in {list, tuple}:
        _fail()
    _bound(max_rows, MAX_ROWS)
    _bound(max_input_bytes, MAX_BYTES)
    _bound(max_output_bytes, MAX_BYTES)
    if len(resource_rows) > max_rows or len(_json_bytes(resource_rows)) > max_input_bytes:
        _fail("input_bounds")
    return _source_uri(source_uri)


def _output_bounds(resource_index, input_rows, edges, used_bytes, resource_edges, resource_bytes, maximum):
    error = FHIRCatalogExtractionError("registry_fhir_catalog_output_bounds")
    error.bounds = {
        "limit": "edges" if edges > MAX_EDGES else "bytes",
        "resource_index": resource_index,
        "input_rows": input_rows,
        "edges": edges,
        "output_bytes": used_bytes,
        "resource_edges": resource_edges,
        "resource_output_bytes": resource_bytes,
        "max_edges": MAX_EDGES,
        "max_output_bytes": maximum,
    }
    raise error


def _extract_catalog_rows(
    resource_rows, profile, source_uri, max_output_bytes, identities, input_rows, resource_offset=0, plan_tiers=False
):
    organizations, edges = [], []
    used_bytes = _EMPTY_OUTPUT_BYTES
    for resource_index, source_row in enumerate(resource_rows, resource_offset):
        resource_type, resource_id, resource_payload = _resource(source_row, profile)
        if (resource_type, resource_id) in identities:
            _fail("duplicate_resource")
        identities.add((resource_type, resource_id))
        is_normalized = profile != "raw_fhir"
        resource_edges, resource_bytes = 0, _EMPTY_OUTPUT_BYTES
        if resource_type == "Organization":
            observation = _organization(source_row, resource_payload, is_normalized)
            organizations.append(observation)
            observation_bytes = len(_json_bytes(asdict(observation)))
            used_bytes += observation_bytes + (len(organizations) > 1)
            resource_bytes += observation_bytes
        else:
            for edge in _resource_edges(source_row, resource_payload, is_normalized, source_uri, plan_tiers):
                edge_bytes = len(_json_bytes(asdict(edge)))
                used_bytes += edge_bytes + bool(edges)
                resource_bytes += edge_bytes + bool(resource_edges)
                resource_edges += 1
                if len(edges) >= MAX_EDGES or used_bytes > max_output_bytes:
                    _output_bounds(
                        resource_index,
                        input_rows,
                        len(edges) + 1,
                        used_bytes,
                        resource_edges,
                        resource_bytes,
                        max_output_bytes,
                    )
                edges.append(edge)
        if used_bytes > max_output_bytes:
            _output_bounds(
                resource_index,
                input_rows,
                len(edges),
                used_bytes,
                resource_edges,
                resource_bytes,
                max_output_bytes,
            )
    return FHIRCatalogBatch(tuple(organizations), tuple(edges), len(resource_rows), used_bytes)


def extract_fhir_catalog_batch(
    resource_rows,
    *,
    profile,
    source_uri=None,
    max_rows=MAX_ROWS,
    max_input_bytes=DEFAULT_BYTES,
    max_output_bytes=DEFAULT_BYTES,
    plan_tiers=False,
):
    """Extract source facts only; hashes, local references and names grant no authority."""
    source_uri = _extraction_input(resource_rows, profile, source_uri, max_rows, max_input_bytes, max_output_bytes)
    return _extract_catalog_rows(
        resource_rows, profile, source_uri, max_output_bytes, set(), len(resource_rows), plan_tiers=plan_tiers
    )


def iter_fhir_catalog_batches(
    resource_rows,
    *,
    profile,
    source_uri=None,
    max_rows=MAX_ROWS,
    max_input_bytes=DEFAULT_BYTES,
    max_output_bytes=DEFAULT_BYTES,
    plan_tiers=False,
):
    """Split a validated input page at resource boundaries, preserving every bounded resource."""
    source_uri = _extraction_input(resource_rows, profile, source_uri, max_rows, max_input_bytes, max_output_bytes)
    organizations, edges, identities = [], [], set()
    source_rows, used_bytes = 0, _EMPTY_OUTPUT_BYTES
    for resource_index, source_row in enumerate(resource_rows):
        resource = _extract_catalog_rows(
            (source_row,),
            profile,
            source_uri,
            max_output_bytes,
            identities,
            len(resource_rows),
            resource_index,
            plan_tiers,
        )
        combined_bytes = (
            used_bytes
            + resource.output_bytes
            - _EMPTY_OUTPUT_BYTES
            + bool(organizations and resource.organizations)
            + bool(edges and resource.edges)
        )
        if source_rows and (len(edges) + len(resource.edges) > MAX_EDGES or combined_bytes > max_output_bytes):
            yield FHIRCatalogBatch(tuple(organizations), tuple(edges), source_rows, used_bytes)
            organizations, edges, source_rows = [], [], 0
            combined_bytes = resource.output_bytes
        organizations.extend(resource.organizations)
        edges.extend(resource.edges)
        source_rows += resource.source_rows
        used_bytes = combined_bytes
    if source_rows:
        yield FHIRCatalogBatch(tuple(organizations), tuple(edges), source_rows, used_bytes)


_PAGE_SQL = """WITH page AS MATERIALIZED (
  SELECT resource_type,resource_id,payload_hash,payload_json,
    octet_length(payload_json::text)+octet_length(resource_type)+octet_length(resource_id)+256 AS row_bytes
  FROM (
    -- Two branches keep both the cursor and the type list as index keys
    (SELECT resource_type,resource_id,payload_hash,payload_json FROM {resources}
      WHERE dataset_id=$1 AND resource_type COLLATE "C"=$3::text AND $3::text=ANY($2::text[])
        AND resource_id COLLATE "C">$4::text COLLATE "C"
      ORDER BY resource_type COLLATE "C",resource_id COLLATE "C" LIMIT $5)
    UNION ALL
    (SELECT resource_type,resource_id,payload_hash,payload_json FROM {resources}
      WHERE dataset_id=$1 AND resource_type COLLATE "C"=ANY($2::text[])
        AND resource_type COLLATE "C">$3::text COLLATE "C"
      ORDER BY resource_type COLLATE "C",resource_id COLLATE "C" LIMIT $5)
  ) cursor_page
  ORDER BY resource_type COLLATE "C",resource_id COLLATE "C" LIMIT $5
), bounded AS (
  SELECT *,sum(row_bytes) OVER(ORDER BY resource_type COLLATE "C",resource_id COLLATE "C") AS page_bytes,
    row_number() OVER(ORDER BY resource_type COLLATE "C",resource_id COLLATE "C") AS ordinal FROM page
)
SELECT resource_type,resource_id,payload_hash,row_bytes,
  CASE WHEN row_bytes<=$6 THEN payload_json::jsonb::text END AS payload_json
FROM bounded WHERE ordinal=1 OR page_bytes<=$6
ORDER BY resource_type COLLATE "C",resource_id COLLATE "C"
"""


def _selected_resource_types(resource_types):
    if type(resource_types) is not tuple or not resource_types:
        _fail()
    if any(type(resource_type) is not str or resource_type not in RESOURCE_TYPES for resource_type in resource_types):
        _fail()
    if len(set(resource_types)) != len(resource_types):
        _fail()


def fhir_catalog_resource_relation(*, schema_name, resource_relation=None):
    """Quote configured named storage for a logical dataset read."""
    from db.plan_release_storage import storage_relation

    if resource_relation is None:
        return storage_relation(schema_name, "provider_directory_dataset_resource")
    if type(resource_relation) is not dict or set(resource_relation) != {"schema", "name"}:
        _fail("resource_relation_invalid")
    if resource_relation["schema"] != schema_name:
        _fail("resource_relation_invalid")
    return storage_relation(resource_relation["schema"], resource_relation["name"])


def _validate_fhir_catalog_page_scope(schema_name, dataset_id, after_resource, resource_types):
    """Validate the physical dataset and exact keyset cursor before page reads."""
    if type(schema_name) is not str or re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,62}", schema_name) is None:
        _fail()
    if _text(dataset_id, 128, strip=False) != dataset_id or not dataset_id or dataset_id.strip() != dataset_id:
        _fail()
    if after_resource is not None and (
        type(after_resource) is not tuple
        or len(after_resource) != 2
        or after_resource[0] not in resource_types
        or not is_source_resource_id_for_kind(after_resource[0], after_resource[1])
    ):
        _fail()


async def iter_fhir_catalog_raw_pages(
    connection,
    *,
    schema_name,
    dataset_id,
    after_resource=None,
    page_rows=MAX_ROWS,
    page_bytes=DEFAULT_BYTES,
    resource_types=RESOURCE_TYPES,
    resource_relation=None,
):
    """Read admitted immutable data in a caller-owned repeatable snapshot; never commit."""
    _bound(page_rows, MAX_ROWS)
    _bound(page_bytes, MAX_BYTES)
    _selected_resource_types(resource_types)
    _validate_fhir_catalog_page_scope(schema_name, dataset_id, after_resource, resource_types)
    if not connection.is_in_transaction():
        _fail("transaction_required")
    isolation = await connection.fetchval("SELECT current_setting('transaction_isolation')")
    if isolation not in {"repeatable read", "serializable"}:
        _fail("transaction_required")
    resources = fhir_catalog_resource_relation(schema_name=schema_name, resource_relation=resource_relation)
    from process.provider_directory_compact_edition import compact_catalog_page, compact_edition_tables

    compact_tables = await compact_edition_tables(connection, schema_name) if resource_relation is None else None
    cursor = after_resource or ("", "")
    query = _PAGE_SQL.format(resources=resources)
    while True:
        if not connection.is_in_transaction():
            _fail("transaction_required")
        source_records = (
            await connection.fetch(query, dataset_id, resource_types, *cursor, page_rows, page_bytes)
            if compact_tables is None
            else await compact_catalog_page(
                connection,
                compact_tables,
                dataset_id,
                resource_types=resource_types,
                after=cursor,
                page_rows=page_rows,
                page_bytes=page_bytes,
            )
        )
        if not source_records:
            return
        _check_fhir_catalog_page_bounds(source_records, page_bytes)
        cursor = (source_records[-1]["resource_type"], source_records[-1]["resource_id"])
        yield source_records


def _check_fhir_catalog_page_bounds(source_records, page_bytes):
    if any(
        source_record["row_bytes"] > page_bytes or source_record["payload_json"] is None
        for source_record in source_records
    ):
        _fail("page_bounds")


def _decode_fhir_catalog_page(source_records, page_bytes):
    """Decode one SQL-bounded page and reject oversized or invalid payloads."""
    _check_fhir_catalog_page_bounds(source_records, page_bytes)
    source_rows = tuple(
        {key: source_record[key] for key in ("resource_type", "resource_id", "payload_hash", "payload_json")}
        for source_record in source_records
    )
    try:
        source_rows = tuple(
            {**source_row, "payload_json": json.loads(source_row["payload_json"])} for source_row in source_rows
        )
    except TypeError, ValueError:
        _fail()
    if len(_json_bytes(source_rows)) > page_bytes:
        _fail("page_bounds")
    return source_rows


async def iter_fhir_catalog_pages(
    connection,
    *,
    schema_name,
    dataset_id,
    after_resource=None,
    page_rows=MAX_ROWS,
    page_bytes=DEFAULT_BYTES,
    resource_types=RESOURCE_TYPES,
    resource_relation=None,
):
    """Decode admitted immutable pages without changing their snapshot or bounds."""
    async for source_records in iter_fhir_catalog_raw_pages(
        connection,
        schema_name=schema_name,
        dataset_id=dataset_id,
        after_resource=after_resource,
        page_rows=page_rows,
        page_bytes=page_bytes,
        resource_types=resource_types,
        resource_relation=resource_relation,
    ):
        yield _decode_fhir_catalog_page(source_records, page_bytes)
