# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Pinned, indexed FHIR metadata reads with bounded visible relationships."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import asdict, dataclass, replace
from datetime import date, datetime
from functools import lru_cache
from uuid import UUID

import asyncpg

from db.plan_release_storage import storage_identifier
from db.registry_fhir_catalog import (
    MAX_CORE_BYTES,
    NESTED_LIMIT,
    NETWORK_COMPANY_ROLLUP_TABLE,
    NETWORK_COMPANY_TABLE,
    SNAPSHOT_COLUMNS,
    VIEW,
)
from db.registry_schema import registry_schema
from process.network_approved_source_bindings import RegistryNetworkSourceCoordinates
from process.network_compact_layout import CompactNetworkLayout
from process.network_published_api_pin import read_published_api_pin
from process.registry_catalog_policy import RegistryOrganizationVisibility
from process.registry_network_catalog_read import (
    RegistryNetworkCatalogError,
    RegistryNetworkCatalogQuery,
    catalog_binding_document,
    catalog_closed_json,
    catalog_directory_relation,
    catalog_exclusions,
    catalog_integer,
    catalog_network_document,
    catalog_text,
    catalog_uuid,
)

_DIGEST = re.compile(r"[0-9a-f]{64}\Z")
_FHIR_ID = re.compile(r"[A-Za-z0-9.-]{1,64}\Z")
_STATE_CODE = re.compile(r"[A-Z0-9]{2,8}\Z")
_MAX_NESTED_OFFSET = 1_000_000
_RELATIONSHIP_FIELDS = {
    "relationship_id",
    "source_id",
    "plan",
    "organization_reference",
    "company_role",
    "company",
    "group",
    "resolution_status",
    "resolution_reason",
}
_BINDING_METADATA = {"metadata_sha256", "accepted_at", "status"}
_NETWORK_FIELDS = {
    "network_id",
    "display_name",
    "aliases",
    "archived",
    "revision",
    "directory_available",
    "priceable",
    "benefit_codes",
    "matching_relationships",
    "source_bindings",
}


def _invalid(reason="document_invalid"):
    raise RegistryNetworkCatalogError("registry_network_catalog_" + reason)


def _digest(encoded):
    if type(encoded) is not str or _DIGEST.fullmatch(encoded) is None:
        _invalid()
    return encoded


def _search_text(text):
    if type(text) is not str:
        _invalid("request_invalid")
    text = text.strip()
    catalog_text(text, 512)
    if len(text) < 3:
        _invalid("request_invalid")
    return text


def _normalize_state_codes(raw_state) -> tuple[str, ...]:
    if raw_state is None or raw_state == ():
        return ()
    if type(raw_state) is str:
        if not raw_state or len(raw_state) > 512:
            _invalid("request_invalid")
        tokens = [part.strip().upper() for part in raw_state.split(",")]
    elif type(raw_state) in (list, tuple):
        if not raw_state or any(type(entry) is not str for entry in raw_state):
            _invalid("request_invalid")
        tokens = list(raw_state)
    else:
        _invalid("request_invalid")
    if (
        not 1 <= len(tokens) <= 60
        or len(set(tokens)) != len(tokens)
        or any(_STATE_CODE.fullmatch(code) is None for code in tokens)
    ):
        _invalid("request_invalid")
    return tuple(sorted(tokens))


@dataclass(frozen=True)
class FHIRCatalogQuery:
    limit: int = 25
    offset: int = 0
    generation_id: int | None = None
    metadata_generation: str | None = None
    search: str | None = None
    archived: bool | None = False
    source: RegistryNetworkSourceCoordinates | None = None
    benefit_code: str | None = None
    company_id: str | None = None
    group_id: str | None = None
    company_search: str | None = None
    plan_search: str | None = None
    relationship_offset: int = 0
    binding_offset: int = 0
    continuation_scope_sha256: str | None = None
    include_stats: bool | None = None
    state: tuple[str, ...] = ()
    state_mode: str = "any"
    state_scope: str = "any"

    def __post_init__(self):
        if self.include_stats is not None and type(self.include_stats) is not bool:
            _invalid("request_invalid")
        normalized_states = _normalize_state_codes(self.state)
        object.__setattr__(self, "state", normalized_states)
        mode = "any" if self.state_mode is None else self.state_mode
        scope_kind = "any" if self.state_scope is None else self.state_scope
        if (
            type(mode) is not str
            or mode not in {"any", "all"}
            or type(scope_kind) is not str
            or scope_kind not in {"any", "core"}
            or (not normalized_states and (mode != "any" or scope_kind != "any"))
        ):
            _invalid("request_invalid")
        object.__setattr__(self, "state_mode", mode)
        object.__setattr__(self, "state_scope", scope_kind)
        RegistryNetworkCatalogQuery(
            self.limit, self.offset, self.generation_id, self.search, self.archived, self.source, self.benefit_code
        )
        try:
            if self.metadata_generation is not None:
                _digest(self.metadata_generation)
            if self.continuation_scope_sha256 is not None:
                _digest(self.continuation_scope_sha256)
            for identifier in (self.company_id, self.group_id):
                if identifier is not None:
                    catalog_uuid(identifier)
        except RegistryNetworkCatalogError:
            _invalid("request_invalid")
        for field in ("company_search", "plan_search"):
            if getattr(self, field) is not None:
                object.__setattr__(self, field, _search_text(getattr(self, field)))
        for offset in (self.relationship_offset, self.binding_offset):
            catalog_integer(offset, _MAX_NESTED_OFFSET, minimum=0)
        if any((self.offset, self.relationship_offset, self.binding_offset)) and (
            self.metadata_generation is None or self.continuation_scope_sha256 is None
        ):
            _invalid("request_invalid")


def _literal_pattern(text):
    if text is None:
        return None
    escaped = text.lower().replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return "%" + "%".join(escaped.split()) + "%"


def _object(document, fields):
    if type(document) is not dict or set(document) != fields:
        _invalid()


def _nullable_text(text, maximum):
    if text is not None:
        catalog_text(text, maximum)


def _plan_document(plan):
    if plan is None:
        return
    fields = {"resource_id", "scope_path", "display_name", "valid_from", "valid_to"}
    if type(plan) is dict and "aliases" in plan:
        fields.add("aliases")
        aliases = plan["aliases"]
        if type(aliases) is not list or len(aliases) > 100:
            _invalid()
        for alias in aliases:
            if len(catalog_text(alias, 512).encode()) > 512:
                _invalid()
        if len(set(aliases)) != len(aliases):
            _invalid()
    _object(plan, fields)
    if type(plan["resource_id"]) is not str or _FHIR_ID.fullmatch(plan["resource_id"]) is None:
        _invalid()
    catalog_text(plan["scope_path"], 512)
    _nullable_text(plan["display_name"], 512)
    for field in ("valid_from", "valid_to"):
        _nullable_text(plan[field], 64)


def _group_document(group, resolution_status):
    if group is None:
        return
    _object(group, {"group_id", "display_name", "group_kind", "relationship_kind", "valid_from", "valid_to"})
    if group["group_kind"] not in {"corporate_parent", "naic_group"} or group["relationship_kind"] not in {
        "reported_affiliation",
        "verified_ownership",
        "verified_no_affiliation",
    }:
        _invalid()
    if group["group_id"] is not None:
        catalog_uuid(group["group_id"])
        catalog_text(group["display_name"], 512)
    elif group["display_name"] is not None or (
        group["relationship_kind"] != "verified_no_affiliation" and resolution_status == "resolved"
    ):
        _invalid()
    if group["relationship_kind"] == "verified_no_affiliation" and group["group_id"] is not None:
        _invalid()
    for field in ("valid_from", "valid_to"):
        if group[field] is not None and (
            type(group[field]) is not str or date.fromisoformat(group[field]).isoformat() != group[field]
        ):
            _invalid()
    if group["valid_from"] is not None and group["valid_to"] is not None and group["valid_to"] < group["valid_from"]:
        _invalid()


def fhir_catalog_relationship_document(document):
    """Validate a closed relationship while preserving explicit unresolved and manual links."""
    _object(document, _RELATIONSHIP_FIELDS)
    _digest(document["relationship_id"])
    catalog_text(document["source_id"], 128)
    _plan_document(document["plan"])
    _nullable_text(document["organization_reference"], 2048)
    if document["company_role"] not in {None, "insurer", "administrator"}:
        _invalid()
    if document["resolution_status"] not in {"resolved", "unresolved", "conflict"}:
        _invalid()
    _nullable_text(document["resolution_reason"], 128)
    company = document["company"]
    if company is not None:
        _object(company, {"company_id", "display_name"})
        catalog_uuid(company["company_id"])
        catalog_text(company["display_name"], 512)
        is_manual_link = (
            document["source_id"] == "registry-manual"
            and document["plan"] is None
            and document["organization_reference"] is None
        )
        if document["company_role"] is None and not is_manual_link:
            _invalid()
    _group_document(document["group"], document["resolution_status"])
    return document


_relationship_document = fhir_catalog_relationship_document


def _binding_metadata(binding):
    _digest(binding["metadata_sha256"])
    accepted_at = binding["accepted_at"]
    if type(accepted_at) is not str or not accepted_at.endswith("Z") or len(accepted_at) > 40:
        _invalid()
    parsed = datetime.fromisoformat(accepted_at)
    if parsed.utcoffset() is None or parsed.utcoffset().total_seconds() != 0:
        _invalid()
    if binding["status"] not in {"current", "last_good"}:
        _invalid()


def fhir_catalog_binding_document(binding, *, network_id=None):
    """Validate enriched binding metadata and its exact legacy or retained source scope."""
    if type(binding) is not dict or not _BINDING_METADATA <= binding.keys():
        _invalid()
    legacy_by_field = {key: entry for key, entry in binding.items() if key not in _BINDING_METADATA}
    scope = legacy_by_field.get("source_scope")
    if legacy_by_field.get("producer_id") == "registry-fhir-catalog-v1":
        _catalog_binding_document(legacy_by_field)
    elif (
        legacy_by_field.get("source_system") == "fhir"
        and type(scope) is dict
        and set(scope) == {"organization_id", "capture_sha256"}
    ):
        if legacy_by_field.get("producer_id") not in {
            "registry-retained-normalized-fhir-v1",
            "registry-source-fhir-witness-v1",
        }:
            _invalid()
        if type(scope["organization_id"]) is not str or _FHIR_ID.fullmatch(scope["organization_id"]) is None:
            _invalid()
        _digest(scope["capture_sha256"])
        _fhir_binding_fields(legacy_by_field)
    else:
        catalog_binding_document(legacy_by_field, network_id=network_id)
    _binding_metadata(binding)
    return binding


_fhir_binding_document = fhir_catalog_binding_document


def _catalog_binding_document(binding):
    _fhir_binding_fields(binding)
    if binding["source_system"] != "fhir" or binding["producer_id"] != "registry-fhir-catalog-v1":
        _invalid()
    scope = binding["source_scope"]
    if type(scope) is dict and scope.get("kind") == "uhc_plan_tier_v1":
        from process.registry_fhir_plan_tier import UHC_PROVIDER_FILE_SOURCE_ID, source_key, validate_binding_scope

        tier = validate_binding_scope(scope, binding["producer_id"])
        if (
            binding["source_id"] != UHC_PROVIDER_FILE_SOURCE_ID
            or binding["source_key"] != source_key(tier)
            or binding["evidence_id"] != scope["source_generation"] + ":" + source_key(tier)
        ):
            _invalid()
        return
    _object(scope, {"organization_id", "source_generation"})
    organization_id = scope["organization_id"]
    if type(organization_id) is not str or _FHIR_ID.fullmatch(organization_id) is None:
        _invalid()
    _digest(scope["source_generation"])
    if (
        binding["source_key"] != organization_id
        or binding["evidence_id"] != scope["source_generation"] + ":Organization/" + organization_id
    ):
        _invalid()


def _fhir_binding_fields(binding):
    coordinates = {"source_system", "source_id", "dataset_schema", "dataset_id", "producer_id", "edition_id"}
    _object(
        binding,
        coordinates
        | {"namespace", "binding_id", "revision", "source_key", "source_scope", "evidence_id", "evidence_sha256"},
    )
    if binding["namespace"] != "source_binding":
        _invalid()
    RegistryNetworkSourceCoordinates(**{key: binding[key] for key in coordinates})
    catalog_uuid(binding["binding_id"])
    catalog_integer(binding["revision"], 9223372036854775807)
    catalog_text(binding["source_key"], 512)
    catalog_text(binding["evidence_id"], 512)
    _digest(binding["evidence_sha256"])


def _nested_document(document, validator, offset):
    _object(document, {"total", "offset", "limit", "items", "next_offset"})
    total = catalog_integer(document["total"], 9223372036854775807, minimum=0)
    catalog_integer(document["offset"], _MAX_NESTED_OFFSET, minimum=0)
    catalog_integer(document["limit"], NESTED_LIMIT)
    if document["offset"] != offset or document["limit"] != NESTED_LIMIT or type(document["items"]) is not list:
        _invalid()
    if len(document["items"]) != min(NESTED_LIMIT, max(total - offset, 0)):
        _invalid()
    expected_next = offset + len(document["items"]) if offset + len(document["items"]) < total else None
    if document["next_offset"] is not None:
        catalog_integer(document["next_offset"], _MAX_NESTED_OFFSET + NESTED_LIMIT, minimum=0)
    if document["next_offset"] != expected_next:
        _invalid()
    for entry in document["items"]:
        validator(entry)


def _network_item(document, query):
    from process.network_stats_contract import validate_network_stats_summary_document
    from process.registry_fhir_catalog_source_companies import validate_fhir_catalog_source_company_records

    is_stats_allowed = query.include_stats is True or (query.include_stats is None and "network_stats" in document)
    optional_fields = ({"source_companies"} if "source_companies" in document else set()) | (
        {"network_stats"} if is_stats_allowed else set()
    )
    _object(document, _NETWORK_FIELDS | optional_fields)
    if "source_companies" in document:
        validate_fhir_catalog_source_company_records(document["source_companies"])
    if is_stats_allowed:
        if document["network_stats"] is None and query.include_stats is not True:
            _invalid()
        if document["network_stats"] is not None:
            try:
                validate_network_stats_summary_document(document["network_stats"])
            except ValueError:
                _invalid()
            if query.state:
                stats_states = set(
                    document["network_stats"]["core_states" if query.state_scope == "core" else "states"]
                )
                matched = (
                    set(query.state).issubset(stats_states)
                    if query.state_mode == "all"
                    else bool(stats_states.intersection(query.state))
                )
                if not matched:
                    _invalid()
    legacy_by_field = {
        key: entry
        for key, entry in document.items()
        if key not in {"matching_relationships", "source_bindings", "source_companies", "network_stats"}
    }
    catalog_network_document({**legacy_by_field, "companies": [], "source_bindings": []})
    _nested_document(document["matching_relationships"], _relationship_document, query.relationship_offset)
    _nested_document(
        document["source_bindings"],
        lambda binding: _fhir_binding_document(binding, network_id=document["network_id"]),
        query.binding_offset,
    )
    for field, identity in (("matching_relationships", "relationship_id"), ("source_bindings", "binding_id")):
        entries = document[field]["items"]
        if len({entry[identity] for entry in entries}) != len(entries):
            _invalid()
    return document


_VALIDATED_ROW = {}


async def _validated_snapshot(connection, snapshot):
    """Validate a control row once per process; the same row afterwards needs only its transaction setting."""
    from process.registry_fhir_catalog_custody import validate_fhir_catalog_snapshot_record

    control_values = tuple(snapshot.values())
    if _VALIDATED_ROW.get(snapshot["metadata_generation"]) == control_values and connection.is_in_transaction():
        # The validator applies this before filtered reads; a skipped validation still needs it.
        await connection.execute("SET LOCAL row_security = off")
        return
    await validate_fhir_catalog_snapshot_record(connection, snapshot)
    _VALIDATED_ROW.clear()
    _VALIDATED_ROW[snapshot["metadata_generation"]] = control_values


async def _metadata_pin(connection, query, namespace):
    columns = ",".join(SNAPSHOT_COLUMNS)
    try:
        snapshot = await connection.fetchrow(
            f"SELECT {columns} FROM ("
            f"SELECT {columns} FROM {namespace}.registry_fhir_catalog_snapshot "
            f"WHERE metadata_generation=coalesce($1::text,"
            f"(SELECT metadata_generation FROM {namespace}.network_serving_control WHERE id=1)) "
            f"AND published_at IS NOT NULL OFFSET 0) selected "
            "WHERE CASE WHEN current_setting('transaction_isolation') IN ('repeatable read','serializable') THEN true "
            "ELSE query_to_xml(format('SELECT 1 FROM ONLY %I.%I WHERE false',selected.schema_name,"
            "CASE WHEN to_regclass(format('%I.registry_fhir_catalog_network',selected.schema_name)) IS NOT NULL "
            "THEN 'registry_fhir_catalog_network' ELSE 'registry_fhir_catalog_source' END),true,true,'') IS NOT NULL END",
            query.metadata_generation,
        )
    except asyncpg.UndefinedTableError, asyncpg.InvalidSchemaNameError, asyncpg.LockNotAvailableError:
        _invalid("source_changed")
    if snapshot is None:
        _invalid("source_changed")
    if query.generation_id is not None and snapshot["network_generation"] != query.generation_id:
        relation = namespace + ".network_serving_manifest"
        if await connection.fetchval("SELECT to_regclass($1)", relation) is None:
            _invalid("source_changed")
        retained = await connection.fetchval(
            f"SELECT source_generations->>'fhir_catalog' FROM {relation} WHERE generation_id=$1",
            query.generation_id,
        )
        if retained != snapshot["metadata_generation"]:
            _invalid("source_changed")
    _digest(snapshot["metadata_generation"])
    catalog_integer(snapshot["metadata_approved_revision"], 9223372036854775807, minimum=0)
    storage_identifier(snapshot["schema_name"])
    await _validated_snapshot(connection, snapshot)
    if query.generation_id is not None and snapshot["network_generation"] != query.generation_id:
        return {**dict(snapshot), "_directory_generation": query.generation_id}
    return snapshot


async def _directory_manifest(connection, query, snapshot, control_schema):
    generation = query.generation_id if query.generation_id is not None else snapshot["network_generation"]
    digest = snapshot["manifest_sha256"]
    if (
        (generation is None) != (digest is None)
        or (snapshot["network_generation"] is None) != (digest is None)
        or query.generation_id is not None
        and query.generation_id != snapshot["network_generation"]
        and snapshot.get("_directory_generation") != query.generation_id
    ):
        _invalid("source_changed")
    if (
        not connection.is_in_transaction()
        or await connection.fetchval(
            "SELECT current_setting('transaction_isolation') IN ('repeatable read','serializable') "
            "AND current_setting('transaction_read_only')='on'"
        )
        is not True
    ):
        _invalid("transaction_required")
    if generation is None:
        return None
    catalog_integer(generation, 9223372036854775807)
    _digest(digest)
    manifest, _, _ = await read_published_api_pin(connection, generation, control_schema)
    native_generation = getattr(manifest, "source_generations", {}).get("fhir_catalog")
    if manifest.generation_id != generation:
        _invalid("source_changed")
    if native_generation is not None:
        if (
            native_generation != snapshot["metadata_generation"]
            or manifest.approved_custom_revision < snapshot["metadata_approved_revision"]
        ):
            _invalid("source_changed")
    elif snapshot["network_generation"] != generation or manifest.manifest_sha256 != digest:
        _invalid("source_changed")
    return manifest


def _query_parameters(query, metadata_generation, exclusions, policy, network_id):
    return (
        metadata_generation,
        exclusions,
        tuple(UUID(identifier) for identifier in policy.excluded_company_ids),
        tuple(UUID(identifier) for identifier in policy.excluded_group_ids),
        UUID(query.company_id) if query.company_id else None,
        UUID(query.group_id) if query.group_id else None,
        _literal_pattern(query.company_search),
        _literal_pattern(query.plan_search),
        query.archived,
        _literal_pattern(query.search),
        query.benefit_code,
        query.source.sql_parameters if query.source else None,
        network_id,
        query.offset,
        1 if network_id is not None else query.limit,
        query.relationship_offset,
        query.binding_offset,
        MAX_CORE_BYTES - 2048,
    )


def _continuation_scope(query, manifest, snapshot, exclusions, policy, access_scope_sha256):
    if access_scope_sha256 is None:
        policy_by_field = {
            "excluded_network_ids": exclusions,
            "excluded_company_ids": policy.excluded_company_ids,
            "excluded_group_ids": policy.excluded_group_ids,
        }
        access_scope_sha256 = hashlib.sha256(
            json.dumps(policy_by_field, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
    _digest(access_scope_sha256)
    scope_by_field = {
        "view": VIEW,
        "network_generation": str(manifest.generation_id) if manifest is not None else None,
        "metadata_generation": snapshot["metadata_generation"],
        "access_scope_sha256": access_scope_sha256,
        "query": {
            "search": query.search.lower() if query.search else None,
            "archived": query.archived,
            "source": asdict(query.source) if query.source else None,
            "benefit_code": query.benefit_code,
            "company_id": query.company_id,
            "group_id": query.group_id,
            "company_search": query.company_search.lower() if query.company_search else None,
            "plan_search": query.plan_search.lower() if query.plan_search else None,
        },
    }
    if query.state:
        scope_by_field["query"]["state"] = list(query.state)
        scope_by_field["query"]["state_mode"] = query.state_mode
        scope_by_field["query"]["state_scope"] = query.state_scope
    actual = hashlib.sha256(
        json.dumps(scope_by_field, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()
    ).hexdigest()
    if query.continuation_scope_sha256 is not None and query.continuation_scope_sha256 != actual:
        _invalid("source_changed")
    return actual


_DIRECTORY_AVAILABLE_SQL = """EXISTS(SELECT 1 FROM (
     SELECT provider_system,provider_id,location_id FROM {candidate}.network_membership
     WHERE network_id=page.network_id OFFSET 0) membership
     JOIN LATERAL (SELECT 1 FROM {candidate}.provider_location_binding location
       JOIN {addresses} address
         ON (address.location_key,address.entity_type,address.entity_id)=
            (location.location_key,location.entity_type,location.entity_id)
       WHERE (location.provider_system,location.provider_id,location.location_id)=
             (membership.provider_system,membership.provider_id,membership.location_id)
       LIMIT 1) available ON true)"""


_PAGE_SQL = r"""
WITH source_companies AS MATERIALIZED (
 SELECT source.source_generation,source.status,company.source_id,company.display_name,
   jsonb_build_object('source_id',company.source_id,'endpoint_id',company.endpoint_id,
     'display_name',company.display_name,'provenance',company.provenance) AS document
 FROM jsonb_to_recordset($19::jsonb) source(source_generation text,status text,source_companies jsonb)
 CROSS JOIN LATERAL jsonb_to_recordset(source.source_companies)
   company(source_id text,endpoint_id text,display_name text,provenance text)
 WHERE $12::text[] IS NULL OR company.source_id=($12::text[])[2]
), searched_edges AS MATERIALIZED (
 SELECT edge.network_id,edge.relationship_id FROM {control}.registry_fhir_catalog_relationship edge
 WHERE edge.metadata_generation=$1 AND $10::text IS NOT NULL
   AND (edge.company_search LIKE $10 ESCAPE '\' OR edge.plan_search LIKE $10 ESCAPE '\')
), joined_edges AS NOT MATERIALIZED (
 SELECT edge.network_id,edge.relationship_id,edge.source_id,edge.source_generation,edge.company_search,
   binding.binding_id,split_part(binding.document_json->>'evidence_id',':',1) AS evidence_generation,
   CASE WHEN edge.group_id=ANY($4::uuid[]) THEN
     (edge.document_json-'relationship_id') || jsonb_build_object('group',NULL)
   ELSE edge.document_json-'relationship_id' END AS visible_document,
   edge.group_id=ANY($4::uuid[]) AS redacted
 FROM {control}.registry_fhir_catalog_relationship edge
 LEFT JOIN {control}.registry_fhir_catalog_binding binding
   ON (binding.metadata_generation,binding.network_id,binding.binding_id,binding.source_id)=
      (edge.metadata_generation,edge.network_id,edge.binding_id,edge.source_id)
 WHERE edge.metadata_generation=$1
   AND (edge.source_id='registry-manual' OR binding.binding_id IS NOT NULL)
   AND (edge.company_id IS NULL OR NOT edge.company_id=ANY($3::uuid[]))
   AND ($5::uuid IS NULL OR edge.company_id=$5)
   AND ($6::uuid IS NULL OR (edge.group_id=$6 AND NOT edge.group_id=ANY($4::uuid[])))
   AND ($8::text IS NULL OR edge.plan_search LIKE $8 ESCAPE '\')
   AND ($12::text[] IS NULL OR ARRAY[binding.document_json->>'source_system',binding.document_json->>'source_id',
     binding.document_json->>'dataset_schema',binding.document_json->>'dataset_id',
     binding.document_json->>'producer_id',binding.document_json->>'edition_id']=$12)
), matching_edges AS NOT MATERIALIZED (
 SELECT network_id,relationship_id,source_generation,binding_id,visible_document,redacted FROM joined_edges edge
 WHERE $7::text IS NULL OR edge.company_search LIKE $7 ESCAPE '\'
   OR ($5::uuid IS NULL AND $6::uuid IS NULL AND edge.source_id<>'registry-manual'
     AND EXISTS(SELECT 1 FROM source_companies company
       WHERE company.source_generation=edge.source_generation
         AND company.source_generation=edge.evidence_generation
         AND lower(company.display_name) LIKE $7 ESCAPE '\'))
), {edge_networks}
), visible_edges AS NOT MATERIALIZED (
 SELECT network_id,visible_document,
   -- Use the source of the same representative relationship when redaction groups several documents.
   (min(ARRAY[relationship_id,source_generation]))[2] AS source_generation,
   (CASE WHEN bool_or(redacted)
     THEN encode(sha256(convert_to(visible_document::text,'UTF8')),'hex')
     ELSE min(relationship_id) END) COLLATE "default" AS relationship_id
 FROM matching_edges GROUP BY network_id,visible_document
), source_label_networks AS MATERIALIZED (
 SELECT DISTINCT binding.network_id,lower(company.display_name) LIKE $10 ESCAPE '\' AS broad_match
 FROM source_companies company
 -- Each label reads its own evidence range by index; OFFSET 0 keeps the planner from hashing every binding.
 CROSS JOIN LATERAL (SELECT candidate.network_id,candidate.binding_id,candidate.document_json
   FROM {control}.registry_fhir_catalog_binding candidate
   WHERE candidate.metadata_generation=$1
     AND (candidate.document_json->>'evidence_id') COLLATE "C">=company.source_generation
     AND (candidate.document_json->>'evidence_id') COLLATE "C"<company.source_generation||';'
     AND split_part(candidate.document_json->>'evidence_id',':',1)=company.source_generation
   OFFSET 0) binding
 WHERE $5::uuid IS NULL AND $6::uuid IS NULL
   AND ($7::text IS NOT NULL OR $10::text IS NOT NULL)
   AND ($7::text IS NULL OR lower(company.display_name) LIKE $7 ESCAPE '\')
   AND ($12::text[] IS NULL OR ARRAY[binding.document_json->>'source_system',binding.document_json->>'source_id',
     binding.document_json->>'dataset_schema',binding.document_json->>'dataset_id',
     binding.document_json->>'producer_id',binding.document_json->>'edition_id']=$12)
   AND ($8::text IS NULL OR EXISTS(SELECT 1 FROM {label_edges} edge
     WHERE edge.network_id=binding.network_id AND edge.binding_id=binding.binding_id
       AND edge.source_generation=company.source_generation))
), filtered AS MATERIALIZED (
 SELECT network.* FROM {control}.registry_fhir_catalog_network network
 WHERE network.metadata_generation=$1 AND NOT network.network_id=ANY($2::integer[])
   AND ($9::boolean IS NULL OR network.archived=$9)
   AND ($10::text IS NULL OR network.search_name LIKE $10 ESCAPE '\'
     OR network.network_id IN ({searched_networks})
     OR network.network_id IN (SELECT network_id FROM source_label_networks WHERE broad_match))
   AND ($11::text IS NULL OR $11=ANY(network.benefit_codes))
   AND ($12::text[] IS NULL OR EXISTS(SELECT 1 FROM {control}.registry_fhir_catalog_binding binding
     WHERE binding.metadata_generation=$1 AND binding.network_id=network.network_id
       AND ARRAY[binding.document_json->>'source_system',binding.document_json->>'source_id',
         binding.document_json->>'dataset_schema',binding.document_json->>'dataset_id',
         binding.document_json->>'producer_id',binding.document_json->>'edition_id']=$12))
   AND ($13::integer IS NULL OR network.network_id=$13){network_stats_filter}
   AND (($5::uuid IS NULL AND $6::uuid IS NULL AND $7::text IS NULL AND $8::text IS NULL)
     OR network.network_id IN (SELECT network_id FROM edge_networks)
     OR ($7::text IS NOT NULL AND network.network_id IN (SELECT network_id FROM source_label_networks)))
), page AS MATERIALIZED (
 SELECT * FROM filtered ORDER BY lower(display_name) COLLATE "C",network_id OFFSET $14 LIMIT $15
), documents AS MATERIALIZED (
 SELECT page.network_id,page.display_name,jsonb_build_object(
   'network_id',page.network_id,'display_name',page.display_name,'aliases',page.aliases,
   'archived',page.archived,'revision',page.revision,'priceable',NULL,'benefit_codes',page.benefit_codes,
   'directory_available',{directory_available},
   'source_companies',coalesce((SELECT jsonb_agg(selected.document ORDER BY selected.source_id COLLATE "C")
     FROM (SELECT DISTINCT ON (company.source_id COLLATE "C") company.source_id,company.document
       FROM source_companies company JOIN {control}.registry_fhir_catalog_binding binding
         ON company.source_generation=split_part(binding.document_json->>'evidence_id',':',1)
       WHERE binding.metadata_generation=$1 AND binding.network_id=page.network_id
         AND ($12::text[] IS NULL OR ARRAY[binding.document_json->>'source_system',binding.document_json->>'source_id',
           binding.document_json->>'dataset_schema',binding.document_json->>'dataset_id',
           binding.document_json->>'producer_id',binding.document_json->>'edition_id']=$12)
       ORDER BY company.source_id COLLATE "C",(company.status='current') DESC,
         company.source_generation COLLATE "C") selected),'[]'::jsonb),
   'matching_relationships',jsonb_build_object('total',relationships.total,'offset',$16::integer,
     'limit',5,'items',relationships.documents,'next_offset',
       CASE WHEN $16+jsonb_array_length(relationships.documents)<relationships.total
         THEN $16+jsonb_array_length(relationships.documents) END),
   'source_bindings',jsonb_build_object('total',bindings.total,'offset',$17::integer,
     'limit',5,'items',bindings.documents,'next_offset',
       CASE WHEN $17+jsonb_array_length(bindings.documents)<bindings.total
         THEN $17+jsonb_array_length(bindings.documents) END)){network_stats_projection} AS document
 FROM page
{relationships} CROSS JOIN LATERAL (
   SELECT (SELECT count(*) FROM {control}.registry_fhir_catalog_binding binding
     WHERE binding.metadata_generation=$1 AND binding.network_id=page.network_id) AS total,
     coalesce((SELECT jsonb_agg(selected.document_json ORDER BY selected.binding_id)
       FROM (SELECT binding_id,document_json FROM {control}.registry_fhir_catalog_binding binding
         WHERE binding.metadata_generation=$1 AND binding.network_id=page.network_id
         ORDER BY binding_id OFFSET $17 LIMIT 5) selected),'[]'::jsonb) AS documents
 ) bindings
), sized AS (
 SELECT *,sum(octet_length(document::text)+1) OVER(
   ORDER BY lower(display_name) COLLATE "C",network_id) AS bytes FROM documents
)
SELECT (SELECT count(*) FROM filtered)::bigint AS total,
 coalesce((SELECT jsonb_agg(document ORDER BY lower(display_name) COLLATE "C",network_id)
   FROM sized WHERE bytes<=$18),'[]'::jsonb)::text AS rows_json
"""


_EDGE_NETWORKS_SQL = r"""edge_networks AS MATERIALIZED (
 -- A source-labelled edge always has its network in source_label_networks, so only direct matches are read here.
 SELECT DISTINCT network_id FROM joined_edges edge
 WHERE ($5::uuid IS NOT NULL OR $6::uuid IS NOT NULL OR $7::text IS NOT NULL OR $8::text IS NOT NULL)
   AND ($7::text IS NULL OR edge.company_search LIKE $7 ESCAPE '\')"""


# Each InsurancePlan edge carries the same plan-level aliases. Read one observation by primary key
# for each returned plan, including from snapshots that predate aliases in the public response.
def _plan_aliases_sql(control, document, source_generation):
    return f"""CASE WHEN jsonb_typeof({document}->'plan')='object' THEN
       jsonb_set({document},'{{plan,aliases}}',coalesce((
         SELECT observation.document_json->'plan_aliases' FROM {control}.registry_fhir_catalog_observation observation
         WHERE observation.source_generation={source_generation} AND observation.resource_type='InsurancePlan'
           AND observation.resource_id={document}#>>'{{plan,resource_id}}'
           AND observation.observation_kind='edge' AND observation.ordinal=0),'[]'::jsonb))
     ELSE {document} END"""


_GROUPED_RELATIONSHIPS_SQL = r"""SELECT count(*) AS total,coalesce(jsonb_agg({document}
       || jsonb_build_object('relationship_id',numbered.relationship_id) ORDER BY numbered.relationship_id)
     FILTER (WHERE numbered.position>$16 AND numbered.position<=$16+5),'[]'::jsonb) AS documents
   FROM (SELECT edge.visible_document,edge.relationship_id,edge.source_generation,
       row_number() OVER (ORDER BY edge.relationship_id) AS position
     FROM visible_edges edge WHERE edge.network_id=page.network_id) numbered"""

_RELATIONSHIPS_SQL = " CROSS JOIN LATERAL (\n   {grouped}\n ) relationships\n"

_SEARCHED_NETWORKS_SQL = r"""SELECT edge.network_id FROM matching_edges edge
       JOIN searched_edges searched USING(network_id,relationship_id)"""

# Each key holds one company and one plan text, so a key that passes the filters and matches the text is an edge
# that does; without plan_search in the key, search keeps the per-edge read above.
_SUMMARY_SEARCHED_NETWORKS_SQL = r"""SELECT summary.network_id FROM company_keys summary
       WHERE summary.company_search LIKE $10 ESCAPE '\' OR summary.plan_search LIKE $10 ESCAPE '\'"""

# The summary holds matching_edges' filter columns per edge key, so it answers those filters exactly.
# Snapshots summarized before plan_search joined the key answer only plan-free reads, without {plan_filter}.
# ||'' keeps per-network probes on the network index; edge_networks repeats the filter in indexable form.
_SUMMARY_PLAN_FILTER = r"""
   AND ($8::text IS NULL OR summary.plan_search||'' LIKE $8 ESCAPE '\')"""
_SUMMARY_PLAN_NETWORKS = r"""
   AND ($8::text IS NULL OR summary.plan_search LIKE $8 ESCAPE '\')"""

_SUMMARY_EDGE_NETWORKS_SQL = r"""label_generations AS MATERIALIZED (
 SELECT DISTINCT source_generation FROM source_companies company
 WHERE $7::text IS NOT NULL AND $5::uuid IS NULL AND $6::uuid IS NULL
   AND lower(company.display_name) LIKE $7 ESCAPE '\'
), company_keys AS NOT MATERIALIZED (
 SELECT summary.* FROM {control}.{summary_table} summary
 WHERE summary.metadata_generation=$1
   AND (summary.company_id IS NULL OR NOT summary.company_id=ANY($3::uuid[]))
   AND ($5::uuid IS NULL OR summary.company_id=$5)
   AND ($6::uuid IS NULL OR (summary.group_id=$6 AND NOT summary.group_id=ANY($4::uuid[]))){plan_filter}
   AND ($12::text[] IS NULL OR EXISTS(SELECT FROM {control}.registry_fhir_catalog_binding binding
     WHERE (binding.metadata_generation,binding.network_id,binding.binding_id,binding.source_id)=
       (summary.metadata_generation,summary.network_id,summary.binding_id,summary.source_id)
       AND ARRAY[binding.document_json->>'source_system',binding.document_json->>'source_id',
         binding.document_json->>'dataset_schema',binding.document_json->>'dataset_id',
         binding.document_json->>'producer_id',binding.document_json->>'edition_id']=$12))
   AND ($7::text IS NULL OR summary.company_search LIKE $7 ESCAPE '\'
     OR (summary.source_id<>'registry-manual' AND summary.source_generation=summary.evidence_generation
       AND summary.source_generation IN (SELECT source_generation FROM label_generations)))
), edge_networks AS MATERIALIZED (
 SELECT DISTINCT network_id FROM company_keys summary
 WHERE ($5::uuid IS NOT NULL OR $6::uuid IS NOT NULL OR $7::text IS NOT NULL OR $8::text IS NOT NULL)
   AND ($7::text IS NULL OR summary.company_search LIKE $7 ESCAPE '\'){plan_networks}"""

# Keys never share a document unless flagged, so totals add up and each key's first ids hold its first documents.
# Redaction can merge documents across keys and nested offsets need every document, so both keep the grouped read.
# Each key's ids are sorted and disjoint from other keys', so the 5 keys with the lowest first id hold the first 5 ids.
_SUMMARY_RELATIONSHIPS_SQL = r""" CROSS JOIN LATERAL (
   SELECT coalesce(sum(summary.relationship_count),0)::bigint AS total,
     $16=0 AND NOT coalesce(bool_or(summary.shared_documents OR summary.group_id=ANY($4::uuid[])),false) AS exact,
     ARRAY(SELECT first.relationship_id FROM (SELECT top.first_relationship_ids FROM company_keys top
         WHERE top.network_id=page.network_id ORDER BY top.first_relationship_ids[1] LIMIT 5) top
       CROSS JOIN unnest(top.first_relationship_ids) first(relationship_id)
       ORDER BY first.relationship_id LIMIT 5) AS first_ids
   FROM company_keys summary WHERE summary.network_id=page.network_id
 ) summary
 CROSS JOIN LATERAL (
   SELECT summary.total,coalesce((SELECT jsonb_agg({document}
       || jsonb_build_object('relationship_id',edge.relationship_id) ORDER BY edge.relationship_id)
     FROM unnest(summary.first_ids) first(relationship_id)
     JOIN {control}.registry_fhir_catalog_relationship edge
       ON edge.metadata_generation=$1 AND edge.relationship_id=first.relationship_id),'[]'::jsonb) AS documents
   WHERE summary.exact
   UNION ALL
   SELECT grouped.* FROM ({grouped}) grouped
   WHERE NOT summary.exact
 ) relationships
"""


_ZERO_NETWORK_STATS_SQL = (
    "jsonb_build_object('total_npi_count',0,'office_npi_count',0,'provider_only_npi_count',0,"
    "'individual_npi_count',0,'organization_npi_count',0,'unique_address_count',0,'unique_location_count',0,"
    "'state_count',0,'states','[]'::jsonb,'core_state_count',0,'core_states','[]'::jsonb,"
    "'county_count',0,'zip5_count',0)"
)


def _network_stats_projection_sql(layout, *, include_stats=None):
    if include_stats is False:
        return ""
    if layout is None or layout.network_stats_schema is None:
        return " || jsonb_build_object('network_stats',NULL)" if include_stats is True else ""
    from process.network_stats_contract import SUMMARY_TABLE

    stats_rel = storage_identifier(layout.network_stats_schema) + "." + storage_identifier(SUMMARY_TABLE)
    return (
        f" || jsonb_build_object('network_stats',coalesce((SELECT jsonb_build_object("
        f"'total_npi_count',st.total_npi_count,'office_npi_count',st.office_npi_count,"
        f"'provider_only_npi_count',st.provider_only_npi_count,'individual_npi_count',st.individual_npi_count,"
        f"'organization_npi_count',st.organization_npi_count,'unique_address_count',st.unique_address_count,"
        f"'unique_location_count',st.unique_location_count,'state_count',st.state_count,'states',to_jsonb(st.states),"
        f"'core_state_count',st.core_state_count,'core_states',to_jsonb(st.core_states),"
        f"'county_count',st.county_count,'zip5_count',st.zip5_count) "
        f"FROM ONLY {stats_rel} st WHERE st.network_id=page.network_id),{_ZERO_NETWORK_STATS_SQL}))"
    )


def _network_stats_filter_sql(layout, query, first_parameter: int) -> tuple[str, tuple]:
    if query is None or not query.state:
        return "", ()
    if layout is None or layout.network_stats_state_search is None:
        _invalid("stats_unavailable")
    from process.network_stats_contract import SUMMARY_TABLE

    stats_rel = storage_identifier(layout.network_stats_state_search) + "." + storage_identifier(SUMMARY_TABLE)
    col = "core_states" if query.state_scope == "core" else "states"
    op = "@>" if query.state_mode == "all" else "&&"
    return (
        f"\n   AND network.network_id IN (SELECT st.network_id FROM ONLY {stats_rel} st "
        f'WHERE st.{col} {op} (${first_parameter}::text[] COLLATE "C"))',
        (list(query.state),),
    )


def _catalog_page_statement(snapshot, manifest, *, summary="", include_stats=None, query=None):
    """summary is "" for the grouped read, "company" for a summary without plan_search, "plan" with it, and "rollup"
    for its roll-up across plans, which answers plan-free reads like "company"."""
    parameters = ()
    directory_available = "false"
    layout = None
    if manifest is not None:
        layout = manifest.compact_layout
        if layout is not None:
            if type(layout) is not CompactNetworkLayout:
                raise ValueError("Verified compact layout is required")
            ref_map = (
                storage_identifier(layout.ref_map.schema_name) + "." + storage_identifier(layout.ref_map.table_name)
            )
            directory_available = (
                f"EXISTS (SELECT FROM ONLY {ref_map} ref WHERE ref.network_id=page.network_id AND ref.row_count>0)"
            )
        else:
            addresses, parameters = catalog_directory_relation(manifest, first_parameter=20)
            directory_available = _DIRECTORY_AVAILABLE_SQL.format(
                candidate=storage_identifier(manifest.schema_name), addresses=addresses
            )
    stats_filter, stats_params = _network_stats_filter_sql(layout, query, 20 + len(parameters))
    parameters = parameters + stats_params
    stats_projection = _network_stats_projection_sql(layout, include_stats=include_stats)
    control = storage_identifier(snapshot["schema_name"])
    edge_networks, relationships, label_edges = (
        (_SUMMARY_EDGE_NETWORKS_SQL, _SUMMARY_RELATIONSHIPS_SQL, "company_keys")
        if summary
        else (_EDGE_NETWORKS_SQL, _RELATIONSHIPS_SQL, "matching_edges")
    )
    plan_filter, plan_networks = (_SUMMARY_PLAN_FILTER, _SUMMARY_PLAN_NETWORKS) if summary == "plan" else ("", "")
    return (
        _PAGE_SQL.format(
            control=control,
            directory_available=directory_available,
            network_stats_filter=stats_filter,
            network_stats_projection=stats_projection,
            edge_networks=edge_networks.format(
                control=control,
                plan_filter=plan_filter,
                plan_networks=plan_networks,
                summary_table=NETWORK_COMPANY_ROLLUP_TABLE if summary == "rollup" else NETWORK_COMPANY_TABLE,
            ),
            relationships=relationships.format(
                control=control,
                document=_plan_aliases_sql(control, "edge.document_json", "edge.source_generation"),
                grouped=_GROUPED_RELATIONSHIPS_SQL.format(
                    document=_plan_aliases_sql(control, "numbered.visible_document", "numbered.source_generation")
                ),
            ),
            label_edges=label_edges,
            searched_networks=_SUMMARY_SEARCHED_NETWORKS_SQL if summary == "plan" else _SEARCHED_NETWORKS_SQL,
        ),
        parameters,
    )


_NETWORK_COMPANY_SCHEMAS = {}


async def _network_summary(connection, schema_name):
    """Published schemas never change, so one lookup per schema decides the summarized statement."""
    if schema_name not in _NETWORK_COMPANY_SCHEMAS:
        namespace = storage_identifier(schema_name) + "."
        summary = await connection.fetchval(
            "SELECT CASE WHEN to_regclass($1) IS NULL THEN '' WHEN NOT EXISTS(SELECT FROM pg_attribute "
            "WHERE attrelid=to_regclass($1) AND attname='plan_search' AND NOT attisdropped) THEN 'company' "
            "WHEN to_regclass($2) IS NULL THEN 'plan' ELSE 'rollup' END",
            namespace + NETWORK_COMPANY_TABLE,
            namespace + NETWORK_COMPANY_ROLLUP_TABLE,
        )
        _NETWORK_COMPANY_SCHEMAS[schema_name] = summary if summary in ("company", "plan", "rollup") else ""
    return _NETWORK_COMPANY_SCHEMAS[schema_name]


def _source_company_parameters(snapshot, policy):
    """Read only immutable labels, hiding unlinked assertions under organization restrictions."""
    if policy.excluded_company_ids or policy.excluded_group_ids:
        return "[]"
    vector = snapshot["source_vector_json"]
    return _source_company_json(vector if type(vector) is str else json.dumps(vector))


@lru_cache(maxsize=2)
def _source_company_json(vector_json):
    """Encode one source vector's validated labels; a published vector never changes."""
    from process.registry_fhir_catalog_source_companies import validate_fhir_catalog_source_companies

    rows = [
        {
            "source_generation": entry["source_generation"],
            "status": entry["status"],
            "source_companies": validate_fhir_catalog_source_companies(entry["source_companies"]),
        }
        for entry in json.loads(vector_json)
        if "source_companies" in entry
    ]
    return json.dumps(rows, ensure_ascii=False, separators=(",", ":"))


def _visible_items(documents, query, exclusions, policy):
    networks = tuple(_network_item(document, query) for document in documents)
    if len({network["network_id"] for network in networks}) != len(networks):
        _invalid()
    for network in networks:
        if network["network_id"] in exclusions:
            _invalid("policy_invalid")
        if (policy.excluded_company_ids or policy.excluded_group_ids) and network.get("source_companies"):
            _invalid("policy_invalid")
        for relationship in network["matching_relationships"]["items"]:
            company, group = relationship["company"], relationship["group"]
            if company is not None and company["company_id"] in policy.excluded_company_ids:
                _invalid("policy_invalid")
            if group is not None and group["group_id"] in policy.excluded_group_ids:
                _invalid("policy_invalid")
    return networks


def _page_document(entry, manifest, snapshot, query, exclusions, policy, continuation_scope_sha256):
    total = catalog_integer(entry["total"], 9223372036854775807, minimum=0)
    documents = catalog_closed_json(entry["rows_json"].encode(), MAX_CORE_BYTES)
    if type(documents) is not list or len(documents) > min(query.limit, max(total - query.offset, 0)):
        _invalid()
    if not documents and query.offset < total:
        _invalid("response_bounds")
    networks = _visible_items(documents, query, exclusions, policy)
    if manifest is None and any(network["directory_available"] for network in networks):
        _invalid()
    page_by_field = {
        "generation": str(manifest.generation_id) if manifest is not None else None,
        "approved_custom_revision": str(manifest.approved_custom_revision) if manifest is not None else None,
        "view": VIEW,
        "metadata_generation": snapshot["metadata_generation"],
        "metadata_approved_revision": str(snapshot["metadata_approved_revision"]),
        "continuation_scope_sha256": continuation_scope_sha256,
        "total": total,
        "offset": query.offset,
        "limit": query.limit,
        "next_offset": query.offset + len(networks) if query.offset + len(networks) < total else None,
        "items": networks,
    }
    if (
        len(json.dumps(page_by_field, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode())
        > MAX_CORE_BYTES
    ):
        _invalid("response_bounds")
    return page_by_field


def _prepare_read_query(query, network_id):
    if type(query) is not FHIRCatalogQuery:
        _invalid("request_invalid")
    if network_id is not None:
        catalog_integer(network_id, 2147483647)
        if query.offset:
            _invalid("request_invalid")
        return replace(query, limit=1)
    if query.relationship_offset or query.binding_offset:
        _invalid("request_invalid")
    return query


def _require_state_search_manifest(query: FHIRCatalogQuery, manifest) -> None:
    if query.state and (
        manifest is None
        or manifest.compact_layout is None
        or manifest.compact_layout.network_stats_state_search is None
    ):
        _invalid("stats_unavailable")


async def _attach_catalog_stats_freshness(
    connection,
    page_by_field: dict,
    *,
    manifest,
    snapshot,
    query: FHIRCatalogQuery,
    control_schema: str,
) -> dict:
    from process.network_stats_contract import validate_network_stats_summary_document
    from process.network_stats_freshness import FreshnessReadScope, resolve_network_stats_freshness

    stats_network_ids = tuple(
        net_item["network_id"] for net_item in page_by_field["items"] if isinstance(net_item.get("network_stats"), dict)
    )
    if not stats_network_ids:
        return page_by_field
    populated_ids = frozenset(
        net_item["network_id"]
        for net_item in page_by_field["items"]
        if isinstance(net_item.get("network_stats"), dict) and net_item["network_stats"].get("total_npi_count", 0) > 0
    )
    freshness_by_net = await resolve_network_stats_freshness(
        connection,
        stats_network_ids,
        FreshnessReadScope(
            manifest=manifest,
            control_schema=control_schema,
            fhir_catalog_schema=snapshot["schema_name"],
            metadata_generation=snapshot["metadata_generation"],
            is_historical_pin=query.generation_id is not None or query.metadata_generation is not None,
            populated_network_ids=populated_ids,
        ),
    )
    updated_items = []
    for net_item in page_by_field["items"]:
        stats_map = net_item.get("network_stats")
        if isinstance(stats_map, dict) and net_item["network_id"] in freshness_by_net:
            merged_stats_map = validate_network_stats_summary_document(
                {**stats_map, **freshness_by_net[net_item["network_id"]]}
            )
            updated_items.append({**net_item, "network_stats": merged_stats_map})
        else:
            updated_items.append(net_item)
    enriched_page_by_field = {**page_by_field, "items": tuple(updated_items)}
    if (
        len(json.dumps(enriched_page_by_field, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode())
        > MAX_CORE_BYTES
    ):
        _invalid("response_bounds")
    return enriched_page_by_field


def _select_catalog_summary_mode(summary: str, query) -> str:
    if summary == "rollup" and (query.plan_search is not None or query.search is not None):
        # Plan filters and text search match plan text, which only the plan-split summary holds.
        return "plan"
    if query.plan_search is not None and summary != "plan":
        return ""
    return summary


async def read_fhir_catalog(
    connection,
    query,
    *,
    excluded_network_ids,
    organization_policy=None,
    control_schema=None,
    network_id=None,
    access_scope_sha256=None,
    include_stats_freshness: bool = False,
):
    """Pin retained metadata and its optional directory attachment without publication locks."""
    query = _prepare_read_query(query, network_id)
    exclusions = catalog_exclusions(excluded_network_ids)
    policy = organization_policy if organization_policy is not None else RegistryOrganizationVisibility()
    if type(policy) is not RegistryOrganizationVisibility:
        _invalid("policy_invalid")
    effective_control = control_schema if control_schema is not None else registry_schema()
    namespace = storage_identifier(effective_control)
    try:
        snapshot = await _metadata_pin(connection, query, namespace)
        manifest = await _directory_manifest(connection, query, snapshot, effective_control)
        _require_state_search_manifest(query, manifest)
        continuation_scope_sha256 = _continuation_scope(
            query, manifest, snapshot, exclusions, policy, access_scope_sha256
        )
        summary = _select_catalog_summary_mode(await _network_summary(connection, snapshot["schema_name"]), query)
        sql, address_parameters = _catalog_page_statement(
            snapshot, manifest, summary=summary, include_stats=query.include_stats, query=query
        )
        entry = await connection.fetchrow(
            sql,
            *(
                _query_parameters(query, snapshot["metadata_generation"], exclusions, policy, network_id)
                + (_source_company_parameters(snapshot, policy),)
                + address_parameters
            ),
        )
        if entry is None:
            _invalid()
        page = _page_document(entry, manifest, snapshot, query, exclusions, policy, continuation_scope_sha256)
        if network_id is not None and (page["total"] != 1 or len(page["items"]) != 1):
            _invalid("detail_denied")
        if include_stats_freshness:
            page = await _attach_catalog_stats_freshness(
                connection, page, manifest=manifest, snapshot=snapshot, query=query, control_schema=effective_control
            )
        return page
    except (asyncpg.PostgresError, KeyError, TypeError, ValueError) as error:
        if isinstance(error, RegistryNetworkCatalogError):
            raise
        raise RegistryNetworkCatalogError("registry_network_catalog_unavailable") from error
