# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded immutable COPY rows from source facts and already allocated network IDs."""

from __future__ import annotations

import hashlib
import re
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime
from uuid import NAMESPACE_URL, UUID, uuid5

from process.network_approved_source_bindings import RegistryNetworkSourceCoordinates
from process.registry_fhir_catalog_enrichment import FHIRCatalogEnrichedRelationship
from process.registry_fhir_catalog_extraction import (
    DEFAULT_BYTES,
    MAX_BYTES,
    FHIRCatalogOrganization,
    fhir_catalog_json_byte_len,
    fhir_catalog_json_bytes,
    fhir_catalog_json_text,
    fhir_catalog_text,
)
from process.registry_network_catalog_read import catalog_binding_document

MAX_RECORDS = 1000
RETAINED_PRODUCER = "registry-retained-normalized-fhir-v1"
PUBLISHED_PRODUCER = "registry-fhir-catalog-v1"
NETWORK_COLUMNS = (
    "metadata_generation",
    "network_id",
    "display_name",
    "aliases",
    "archived",
    "revision",
    "benefit_codes",
    "search_name",
)
RELATIONSHIP_COLUMNS = (
    "metadata_generation",
    "relationship_id",
    "network_id",
    "source_id",
    "source_generation",
    "binding_id",
    "company_id",
    "group_id",
    "company_search",
    "plan_search",
    "document_json",
)
BINDING_COLUMNS = ("metadata_generation", "network_id", "binding_id", "source_id", "document_json")


class FHIRCatalogProjectionError(ValueError):
    """Reject incomplete identity evidence or malformed complete COPY batches."""


@dataclass(frozen=True)
class SourceCatalogContext:
    """The caller admits source custody; these fields only format its pinned evidence."""

    coordinates: RegistryNetworkSourceCoordinates
    source_generation: str
    metadata_generation: str
    accepted_at: datetime
    profile: str
    status: str = "current"
    capture_sha256: str | None = None
    legacy_aliases: tuple[tuple[str, str, str], ...] = ()


@dataclass(frozen=True)
class FHIRCatalogProjectionBatch:
    network_rows: tuple[tuple, ...]
    relationship_rows: tuple[tuple, ...]
    binding_rows: tuple[tuple, ...]
    unresolved_relationships: int


_DIGEST_RE = re.compile(r"[0-9a-f]{64}")
_RESOURCE_ID_RE = re.compile(r"[A-Za-z0-9.-]{1,64}")


def _fail():
    raise FHIRCatalogProjectionError("registry_fhir_catalog_projection_invalid")


def _digest(value):
    if type(value) is not str or _DIGEST_RE.fullmatch(value) is None:
        _fail()
    return value


def _network_id(value):
    if type(value) is not int or not 1 <= value <= 2147483647:
        _fail()
    return value


def _resource_id(value):
    if type(value) is not str or _RESOURCE_ID_RE.fullmatch(value) is None:
        _fail()
    return value


def _uuid(value):
    try:
        parsed = UUID(value) if type(value) is str else None
    except ValueError:
        _fail()
    if parsed is None or not parsed.int or str(parsed) != value:
        _fail()
    return parsed


def _json(value):
    return fhir_catalog_json_bytes(value).decode()


def _validate_context(context):
    if type(context) is not SourceCatalogContext or type(context.coordinates) is not RegistryNetworkSourceCoordinates:
        _fail()
    if context.coordinates.source_system != "fhir" or context.status not in {"current", "last_good"}:
        _fail()
    _digest(context.source_generation)
    _digest(context.metadata_generation)
    if type(context.accepted_at) is not datetime or context.accepted_at.utcoffset() is None:
        _fail()
    if context.profile == "retained_normalized":
        if context.coordinates.producer_id != RETAINED_PRODUCER or context.legacy_aliases:
            _fail()
        _digest(context.capture_sha256)
    elif context.profile == "published_normalized":
        if context.coordinates.producer_id != PUBLISHED_PRODUCER or context.capture_sha256 is not None:
            _fail()
    elif (
        context.profile not in {"raw_fhir", "published_normalized"}
        or context.capture_sha256 is not None
        or context.coordinates.producer_id == RETAINED_PRODUCER
    ):
        _fail()


def _aliases(values):
    if type(values) not in {list, tuple} or len(values) > 100:
        _fail()
    aliases = tuple(fhir_catalog_text(value, 512) for value in values)
    if any(value is None for value in aliases) or len(set(aliases)) != len(aliases):
        _fail()
    return aliases


def _canonical_networks(networks):
    if type(networks) is not tuple or len(networks) > MAX_RECORDS:
        _fail()
    networks_by_id = {}
    for network in networks:
        if type(network) is not dict:
            _fail()
        network_id = _network_id(network.get("network_id"))
        if network_id in networks_by_id:
            _fail()
        if (
            not network.get("display_name")
            or fhir_catalog_text(network["display_name"], 512) != network["display_name"]
        ):
            _fail()
        _aliases(network.get("aliases", []))
        if type(network.get("archived")) is not bool:
            _fail()
        revision = network.get("revision")
        if type(revision) is not int or not 1 <= revision < 2**63:
            _fail()
        networks_by_id[network_id] = network
    return networks_by_id


def _network_map(network_ids, organizations_by_id):
    if type(network_ids) is not tuple or len(network_ids) > MAX_RECORDS:
        _fail()
    ids_by_organization = {}
    for binding in network_ids:
        if type(binding) is not tuple or len(binding) != 2:
            _fail()
        organization_id, network_id = binding
        _resource_id(organization_id)
        _network_id(network_id)
        if organization_id not in organizations_by_id or organization_id in ids_by_organization:
            _fail()
        ids_by_organization[organization_id] = network_id
    return ids_by_organization


def _legacy_alias_map(context):
    if type(context.legacy_aliases) is not tuple or len(context.legacy_aliases) > MAX_RECORDS:
        _fail()
    aliases_by_organization = {}
    for alias in context.legacy_aliases:
        if type(alias) is not tuple or len(alias) != 3:
            _fail()
        resource_id, legacy_uuid, scope = alias
        _resource_id(resource_id)
        _uuid(legacy_uuid)
        if not scope or fhir_catalog_text(scope, 512) != scope or resource_id in aliases_by_organization:
            _fail()
        aliases_by_organization[resource_id] = (legacy_uuid, scope)
    return aliases_by_organization


def _json_string_encoded_bytes(encoded_str, utf8_byte_len):
    """Exact UTF-8 byte length of json.dumps(encoded_str, ensure_ascii=False) for an encoded JSON string."""
    return utf8_byte_len + 2 + encoded_str.count('"') + encoded_str.count("\\")


def _binding_row_output_bytes(network_id, source_id_json_bytes, encoded_document, document_utf8_bytes):
    return (
        111
        + source_id_json_bytes
        + len(str(network_id))
        + _json_string_encoded_bytes(encoded_document, document_utf8_bytes)
    )


def _relationship_row_output_bytes(
    network_id,
    source_id_json_bytes,
    company_id,
    group_id,
    search_pair_json_bytes,
    encoded_document,
    document_utf8_bytes,
):
    return (
        246
        + source_id_json_bytes
        + len(str(network_id))
        + (38 if company_id is not None else 4)
        + (38 if group_id is not None else 4)
        + search_pair_json_bytes
        + _json_string_encoded_bytes(encoded_document, document_utf8_bytes)
    )


def _binding_id(context, resource_id, *, coordinates_by_field=None, binding_ids_by_resource=None):
    if binding_ids_by_resource is not None and resource_id in binding_ids_by_resource:
        return binding_ids_by_resource[resource_id]
    coordinates = asdict(context.coordinates) if coordinates_by_field is None else coordinates_by_field
    key_by_field = {**coordinates, "organization_id": resource_id}
    identifier = uuid5(NAMESPACE_URL, "registry-fhir-catalog/source-binding/v1:" + _json(key_by_field))
    if binding_ids_by_resource is not None:
        binding_ids_by_resource[resource_id] = identifier
    return identifier


def _binding_document(
    context,
    organization,
    aliases_by_organization,
    metadata_sha256,
    *,
    binding_id=None,
    coordinates_by_field=None,
    accepted_at=None,
):
    resource_id = organization.resource_id
    scope_by_field = {"organization_id": resource_id}
    if context.profile == "retained_normalized":
        scope_by_field["capture_sha256"] = context.capture_sha256
    elif context.profile == "published_normalized":
        scope_by_field["source_generation"] = context.source_generation
    else:
        alias = aliases_by_organization.get(resource_id)
        if alias is None:
            _fail()
        scope_by_field.update(legacy_uuid=alias[0], alias_scope=alias[1])
    if accepted_at is None:
        accepted_at = context.accepted_at.astimezone(UTC).isoformat().replace("+00:00", "Z")
    coordinates = asdict(context.coordinates) if coordinates_by_field is None else coordinates_by_field
    resolved_binding_id = (
        _binding_id(context, resource_id, coordinates_by_field=coordinates) if binding_id is None else binding_id
    )
    return {
        "namespace": "source_binding",
        "binding_id": str(resolved_binding_id),
        "revision": 1,
        **coordinates,
        "source_key": resource_id,
        "source_scope": scope_by_field,
        "evidence_id": f"{context.source_generation}:Organization/{resource_id}",
        "evidence_sha256": _digest(organization.source_hash),
        "metadata_sha256": metadata_sha256,
        "accepted_at": accepted_at,
        "status": context.status,
    }


def _network_row_with_size(context, network_id, observations, canonical_by_field):
    if canonical_by_field is None:
        observation = next((item for item in observations if item.name is not None), observations[0])
        if observation.name is not None and type(observation.name) is not str:
            _fail()
        canonical_by_field = {
            "display_name": observation.name or "Organization/" + observation.resource_id,
            "aliases": observation.aliases,
            "archived": False,
            "revision": 1,
        }
    name = canonical_by_field["display_name"]
    aliases = _aliases(canonical_by_field.get("aliases", []))
    codes = canonical_by_field.get("benefit_codes")
    if codes is not None and (
        type(codes) not in {list, tuple}
        or not codes
        or list(codes) != [code for code in ("medical", "dental", "vision") if code in codes]
    ):
        _fail()
    aliases_json, aliases_byte_len = fhir_catalog_json_text(aliases)
    archived = canonical_by_field["archived"]
    revision = canonical_by_field["revision"]
    search_name = "\n".join((name, *aliases)).lower()
    network_row = (
        context.metadata_generation,
        network_id,
        name,
        aliases_json,
        archived,
        revision,
        codes,
        search_name,
    )
    row_bytes = (
        72
        + len(str(network_id))
        + _json_string_encoded_bytes(aliases_json, aliases_byte_len)
        + (4 if archived else 5)
        + len(str(revision))
        + len(fhir_catalog_json_bytes((name, codes, search_name)))
    )
    return network_row, row_bytes


def _network_row(context, network_id, observations, canonical_by_field):
    return _network_row_with_size(context, network_id, observations, canonical_by_field)[0]


@dataclass(slots=True)
class _RelationshipRowState:
    context: SourceCatalogContext
    coordinates_by_field: dict | None
    binding_ids_by_resource: dict | None
    source_id_json_bytes: int
    reviewed_binding_id: UUID | None = None
    uuids_by_text: dict = field(default_factory=dict)


def _cached_uuid(uuids_by_text, value):
    if type(value) is str:
        cached = uuids_by_text.get(value)
        if cached is not None:
            return cached
        parsed = _uuid(value)
        uuids_by_text[value] = parsed
        return parsed
    return _uuid(value)


def _format_relationship_row(state, relationship, relationship_id, network_id, encoded_entry):
    document = relationship.document
    company, group = document.get("company"), document.get("group")
    company_id = _cached_uuid(state.uuids_by_text, company["company_id"]) if company is not None else None
    group_id = (
        _cached_uuid(state.uuids_by_text, group["group_id"])
        if group is not None and group.get("group_id") is not None
        else None
    )
    if encoded_entry is not None:
        encoded, doc_byte_len, search_pair_json_bytes = encoded_entry
    else:
        encoded, doc_byte_len = fhir_catalog_json_text(document)
        search_pair_json_bytes = fhir_catalog_json_byte_len((relationship.company_search, relationship.plan_search))
    if (
        doc_byte_len > 32768
        or type(relationship.company_search) is not str
        or type(relationship.plan_search) is not str
    ):
        _fail()
    context = state.context
    binding_id = (
        state.reviewed_binding_id
        if state.reviewed_binding_id is not None
        else _binding_id(
            context,
            relationship.network_resource_id,
            coordinates_by_field=state.coordinates_by_field,
            binding_ids_by_resource=state.binding_ids_by_resource,
        )
    )
    row_bytes = _relationship_row_output_bytes(
        network_id,
        state.source_id_json_bytes,
        company_id,
        group_id,
        search_pair_json_bytes,
        encoded,
        doc_byte_len,
    )
    relationship_row = (
        context.metadata_generation,
        relationship_id,
        network_id,
        context.coordinates.source_id,
        context.source_generation,
        binding_id,
        company_id,
        group_id,
        relationship.company_search,
        relationship.plan_search,
        encoded,
    )
    return relationship_row, row_bytes


def _relationship_rows_with_size(
    context,
    relationships,
    ids_by_organization,
    *,
    reviewed_binding_id=None,
    encoded_relationships=None,
    coordinates_by_field=None,
    binding_ids_by_resource=None,
    source_id_json_bytes=None,
):
    state = _RelationshipRowState(
        context=context,
        coordinates_by_field=(
            asdict(context.coordinates)
            if coordinates_by_field is None and reviewed_binding_id is None
            else coordinates_by_field
        ),
        binding_ids_by_resource=(
            {} if binding_ids_by_resource is None and reviewed_binding_id is None else binding_ids_by_resource
        ),
        source_id_json_bytes=(
            fhir_catalog_json_byte_len(context.coordinates.source_id)
            if source_id_json_bytes is None
            else source_id_json_bytes
        ),
        reviewed_binding_id=reviewed_binding_id,
    )
    relationship_rows, seen_by_id, unresolved, output_bytes = [], {}, 0, 0
    for index, relationship in enumerate(relationships):
        if type(relationship) is not FHIRCatalogEnrichedRelationship:
            _fail()
        document = relationship.document
        if type(document) is not dict or document.get("source_id") != context.coordinates.source_id:
            _fail()
        relationship_id = _digest(document.get("relationship_id"))
        if relationship_id in seen_by_id:
            if seen_by_id[relationship_id] != relationship:
                _fail()
            continue
        seen_by_id[relationship_id] = relationship
        network_id = ids_by_organization.get(relationship.network_resource_id)
        if document.get("resolution_status") != "resolved" or network_id is None:
            unresolved += 1
        if network_id is None:
            continue
        encoded_entry = encoded_relationships[index] if encoded_relationships is not None else None
        relationship_row, row_bytes = _format_relationship_row(
            state, relationship, relationship_id, network_id, encoded_entry
        )
        output_bytes += row_bytes
        relationship_rows.append(relationship_row)
    return tuple(sorted(relationship_rows, key=lambda entry: entry[1])), unresolved, output_bytes


def _relationship_rows(context, relationships, ids_by_organization, *, reviewed_binding_id=None):
    rows, unresolved, _ = _relationship_rows_with_size(
        context, relationships, ids_by_organization, reviewed_binding_id=reviewed_binding_id
    )
    return rows, unresolved


def _metadata_hash(context, organization, network_id):
    observation = {key: value for key, value in organization.__dict__.items() if key != "source_hash"}
    # The admitted generation binds every plan edge, independently of COPY page boundaries.
    return hashlib.sha256(
        fhir_catalog_json_bytes((context.source_generation, context.profile, network_id, observation))
    ).hexdigest()


def _output_size(row_groups):
    total = 2
    for rows in row_groups:
        for row in rows:
            total += (
                len(fhir_catalog_json_bytes(tuple(str(value) if type(value) is UUID else value for value in row))) + 1
            )
    return total


def _projection_inputs(organizations, relationships, input_metadata, max_output_bytes):
    if (
        type(organizations) is not tuple
        or type(relationships) is not tuple
        or max(len(organizations), len(relationships)) > MAX_RECORDS
    ):
        _fail()
    if type(max_output_bytes) is not int or not 1 <= max_output_bytes <= MAX_BYTES:
        _fail()
    if any(type(organization) is not FHIRCatalogOrganization for organization in organizations):
        _fail()
    if any(type(relationship) is not FHIRCatalogEnrichedRelationship for relationship in relationships):
        _fail()
    orgs_bytes = fhir_catalog_json_byte_len([organization.__dict__ for organization in organizations])
    meta_bytes = fhir_catalog_json_byte_len(input_metadata)
    encoded_relationships = []
    str_bytes_cache = {}
    rels_bytes = 2 + max(len(relationships) - 1, 0)
    for relationship in relationships:
        doc_text, doc_byte_len = fhir_catalog_json_text(relationship.document)
        company_search = relationship.company_search
        if type(company_search) is str:
            cs_bytes = str_bytes_cache.get(company_search)
            if cs_bytes is None:
                cs_bytes = fhir_catalog_json_byte_len(company_search)
                str_bytes_cache[company_search] = cs_bytes
        else:
            cs_bytes = fhir_catalog_json_byte_len(company_search)
        plan_search = relationship.plan_search
        if type(plan_search) is str:
            ps_bytes = str_bytes_cache.get(plan_search)
            if ps_bytes is None:
                ps_bytes = fhir_catalog_json_byte_len(plan_search)
                str_bytes_cache[plan_search] = ps_bytes
        else:
            ps_bytes = fhir_catalog_json_byte_len(plan_search)
        search_pair_json_bytes = 3 + cs_bytes + ps_bytes
        nrid = relationship.network_resource_id
        if nrid is None:
            nrid_json_bytes = 4
        elif type(nrid) is str:
            nrid_json_bytes = str_bytes_cache.get(nrid)
            if nrid_json_bytes is None:
                nrid_json_bytes = fhir_catalog_json_byte_len(nrid)
                str_bytes_cache[nrid] = nrid_json_bytes
        else:
            nrid_json_bytes = fhir_catalog_json_byte_len(nrid)
        rels_bytes += 66 + search_pair_json_bytes + nrid_json_bytes + doc_byte_len
        encoded_relationships.append((doc_text, doc_byte_len, search_pair_json_bytes))
    if 4 + orgs_bytes + rels_bytes + meta_bytes > MAX_BYTES:
        _fail()
    organizations_by_id = {organization.resource_id: organization for organization in organizations}
    if len(organizations_by_id) != len(organizations):
        _fail()
    return organizations_by_id, encoded_relationships


def _projection_organizations(organizations, relationships, input_metadata, max_output_bytes):
    return _projection_inputs(organizations, relationships, input_metadata, max_output_bytes)[0]


def _binding_rows_with_size(
    context,
    organizations_by_id,
    ids_by_organization,
    aliases_by_organization,
    coordinates_by_field,
    binding_ids_by_resource,
    source_id_json_bytes,
):
    accepted_at = context.accepted_at.astimezone(UTC).isoformat().replace("+00:00", "Z")
    observations_by_network, binding_rows, binding_output_bytes = {}, [], 0
    for resource_id, network_id in sorted(ids_by_organization.items()):
        organization = organizations_by_id[resource_id]
        observations_by_network.setdefault(network_id, []).append(organization)
        binding_id = _binding_id(
            context,
            resource_id,
            coordinates_by_field=coordinates_by_field,
            binding_ids_by_resource=binding_ids_by_resource,
        )
        document = _binding_document(
            context,
            organization,
            aliases_by_organization,
            _metadata_hash(context, organization, network_id),
            binding_id=binding_id,
            coordinates_by_field=coordinates_by_field,
            accepted_at=accepted_at,
        )
        encoded, doc_byte_len = fhir_catalog_json_text(document)
        binding_output_bytes += _binding_row_output_bytes(network_id, source_id_json_bytes, encoded, doc_byte_len)
        binding_rows.append(
            (
                context.metadata_generation,
                network_id,
                binding_id,
                context.coordinates.source_id,
                encoded,
            )
        )
    return observations_by_network, tuple(binding_rows), binding_output_bytes


def _format_network_rows(context, observations_by_network, canonical_by_id):
    network_rows, network_output_bytes = [], 0
    for network_id, observations in sorted(observations_by_network.items()):
        network_row, row_bytes = _network_row_with_size(
            context, network_id, observations, canonical_by_id.get(network_id)
        )
        network_rows.append(network_row)
        network_output_bytes += row_bytes
    return tuple(network_rows), network_output_bytes


def format_fhir_catalog_projection(
    organizations, relationships, network_ids, context, *, canonical_networks=(), max_output_bytes=DEFAULT_BYTES
):
    """Format COPY data only; never allocate IDs, publish, archive or rewrite manual heads."""
    _validate_context(context)
    organizations_by_id, encoded_relationships = _projection_inputs(
        organizations, relationships, canonical_networks, max_output_bytes
    )
    ids_by_organization = _network_map(network_ids, organizations_by_id)
    canonical_by_id = _canonical_networks(canonical_networks)
    aliases_by_organization = _legacy_alias_map(context)
    coordinates_by_field = asdict(context.coordinates)
    source_id_json_bytes = fhir_catalog_json_byte_len(context.coordinates.source_id)
    binding_ids_by_resource = {}
    relationship_rows, unresolved, relationship_output_bytes = _relationship_rows_with_size(
        context,
        relationships,
        ids_by_organization,
        encoded_relationships=encoded_relationships,
        coordinates_by_field=coordinates_by_field,
        binding_ids_by_resource=binding_ids_by_resource,
        source_id_json_bytes=source_id_json_bytes,
    )
    observations_by_network, binding_rows, binding_output_bytes = _binding_rows_with_size(
        context,
        organizations_by_id,
        ids_by_organization,
        aliases_by_organization,
        coordinates_by_field,
        binding_ids_by_resource,
        source_id_json_bytes,
    )
    network_rows, network_output_bytes = _format_network_rows(context, observations_by_network, canonical_by_id)
    if 2 + network_output_bytes + relationship_output_bytes + binding_output_bytes > max_output_bytes:
        _fail()
    return FHIRCatalogProjectionBatch(network_rows, relationship_rows, binding_rows, unresolved)


def format_fhir_catalog_relationship_projection(
    organizations, relationships, network_ids, context, *, max_output_bytes=DEFAULT_BYTES
):
    """Format only relationship COPY rows while preserving full context, linkage and bound validation."""
    _validate_context(context)
    organizations_by_id, encoded_relationships = _projection_inputs(organizations, relationships, (), max_output_bytes)
    ids_by_organization = _network_map(network_ids, organizations_by_id)
    aliases_by_organization = _legacy_alias_map(context)
    for resource_id in ids_by_organization:
        organization = organizations_by_id[resource_id]
        _digest(organization.source_hash)
        if organization.name is not None and type(organization.name) is not str:
            _fail()
        _aliases(organization.aliases)
        if context.profile == "raw_fhir" and resource_id not in aliases_by_organization:
            _fail()
    coordinates_by_field = asdict(context.coordinates)
    source_id_json_bytes = fhir_catalog_json_byte_len(context.coordinates.source_id)
    relationship_rows, unresolved, relationship_output_bytes = _relationship_rows_with_size(
        context,
        relationships,
        ids_by_organization,
        encoded_relationships=encoded_relationships,
        coordinates_by_field=coordinates_by_field,
        binding_ids_by_resource={},
        source_id_json_bytes=source_id_json_bytes,
    )
    if 2 + relationship_output_bytes > max_output_bytes:
        _fail()
    return FHIRCatalogProjectionBatch((), relationship_rows, (), unresolved)


def reviewed_fhir_catalog_product_relationship_id(network_id, binding_id, source_generation, relationship_id):
    """Separate reviewed target provenance from automatic Organization relationships."""
    identity = (
        "registry-fhir-catalog/reviewed-product-relationship/v1",
        _network_id(network_id),
        str(_uuid(binding_id)),
        _digest(source_generation),
        _digest(relationship_id),
    )
    return hashlib.sha256(fhir_catalog_json_bytes(identity)).hexdigest()


def _reviewed_product_relationships(relationships, organizations_by_id, binding, network_id, source_generation):
    plan_id = binding["source_scope"]["insurance_plan_id"]
    root_path = re.escape("InsurancePlan/" + plan_id) + r"/normalized_aggregate/(0|[1-9][0-9]*)"
    reviewed_relationships = []
    for relationship in relationships:
        document = relationship.document
        plan = document.get("plan") if type(document) is dict else None
        if (
            type(plan) is not dict
            or plan.get("resource_id") != plan_id
            or type(plan.get("scope_path")) is not str
            or re.fullmatch(root_path, plan["scope_path"]) is None
            or relationship.network_resource_id not in organizations_by_id
        ):
            _fail()
        _digest(organizations_by_id[relationship.network_resource_id].source_hash)
        identifier = reviewed_fhir_catalog_product_relationship_id(
            network_id, binding["binding_id"], source_generation, document.get("relationship_id")
        )
        reviewed_relationships.append(replace(relationship, document={**document, "relationship_id": identifier}))
    return tuple(reviewed_relationships)


def _reviewed_product_network_id(binding, context, canonical_network):
    """Require the approved selector's exact retained coordinates and enclosing target."""
    _validate_context(context)
    if context.profile != "retained_normalized":
        _fail()
    _canonical_networks((canonical_network,))
    network_id = canonical_network["network_id"]
    if canonical_network["archived"]:
        _fail()
    try:
        catalog_binding_document(binding, network_id=network_id)
    except ValueError:
        _fail()
    scope = binding["source_scope"]
    if (
        "insurance_plan_id" not in scope
        or scope["capture_sha256"] != context.capture_sha256
        or any(binding[key] != coordinate for key, coordinate in asdict(context.coordinates).items())
    ):
        _fail()
    return network_id


def format_reviewed_fhir_product_projection(
    organizations,
    relationships,
    binding,
    context,
    *,
    canonical_network,
    plan_source_hash,
    organization_witness_sha256,
    max_output_bytes=DEFAULT_BYTES,
):
    """Format only a reviewed retained plan's binding and target-specific relationships."""
    network_id = _reviewed_product_network_id(binding, context, canonical_network)
    organizations_by_id = _projection_organizations(
        organizations, relationships, (binding, canonical_network), max_output_bytes
    )
    _digest(plan_source_hash)
    _digest(organization_witness_sha256)
    network_ids = tuple((organization.resource_id, network_id) for organization in organizations)
    ids_by_organization = _network_map(network_ids, organizations_by_id)
    reviewed = _reviewed_product_relationships(
        relationships, organizations_by_id, binding, network_id, context.source_generation
    )
    binding_id = _uuid(binding["binding_id"])
    source_id_json_bytes = fhir_catalog_json_byte_len(context.coordinates.source_id)
    relationship_rows, unresolved, relationship_output_bytes = _relationship_rows_with_size(
        context,
        reviewed,
        ids_by_organization,
        reviewed_binding_id=binding_id,
        source_id_json_bytes=source_id_json_bytes,
    )
    fingerprint = (
        "registry-fhir-catalog/reviewed-product-metadata/v1",
        context.source_generation,
        binding,
        plan_source_hash,
        organization_witness_sha256,
    )
    document_by_key = {
        **binding,
        "metadata_sha256": hashlib.sha256(fhir_catalog_json_bytes(fingerprint)).hexdigest(),
        "accepted_at": context.accepted_at.astimezone(UTC).isoformat().replace("+00:00", "Z"),
        "status": context.status,
    }
    encoded_binding, doc_byte_len = fhir_catalog_json_text(document_by_key)
    binding_output_bytes = _binding_row_output_bytes(network_id, source_id_json_bytes, encoded_binding, doc_byte_len)
    binding_rows = (
        (context.metadata_generation, network_id, binding_id, context.coordinates.source_id, encoded_binding),
    )
    if 2 + relationship_output_bytes + binding_output_bytes > max_output_bytes:
        _fail()
    return FHIRCatalogProjectionBatch((), relationship_rows, binding_rows, unresolved)
