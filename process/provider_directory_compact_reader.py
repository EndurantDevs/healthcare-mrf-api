# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Fast compact-storage reader resolving reference tokens in memory instead of SQL LATERAL joins."""

from __future__ import annotations

import asyncio
import json
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any, Mapping

try:
    import meteorjson as orjson
except ImportError:
    orjson = None

from db.plan_release_storage import storage_relation
from process import provider_directory_compact_payload as compact_payload
from process import provider_directory_compact_source_storage as compact_layout
from process import provider_directory_generic_source_storage as generic_storage

MAX_IN_MEMORY_REFERENCE_TOKENS = 5_000_000
MAX_IN_MEMORY_REFERENCE_SETS = 5_000_000
MAX_IN_MEMORY_REFERENCE_SET_ENTRIES = 100_000_000
_TOKEN_LOAD_BATCH_SIZE = 100_000
_SET_LOAD_BATCH_SIZE = 50_000
_MAX_URL_PREFIX_CACHE_ENTRIES = 4_096
_MAX_ENCODED_SET_CACHE_ENTRIES = 65_536
UNSET_COMPACT_READER = object()
_SHARD_REBUILD_READER: ContextVar[Any | None] = ContextVar(
    "provider_directory_shard_rebuild_compact_reader", default=None
)
_COMPACT_SERVING_BINDING: ContextVar[tuple[str, Mapping[str, Any]] | None] = ContextVar(
    "provider_directory_compact_serving_binding", default=None
)


@contextmanager
def compact_shard_rebuild_scope(compact_reader: Any):
    """Bind an active CompactResourceReader for the enclosed proof-shard rebuild."""
    token = _SHARD_REBUILD_READER.set(compact_reader)
    try:
        yield
    finally:
        _SHARD_REBUILD_READER.reset(token)


def active_shard_rebuild_reader() -> Any | None:
    """Return the CompactResourceReader bound to the active proof-shard rebuild, if any."""
    return _SHARD_REBUILD_READER.get()


@contextmanager
def compact_serving_scope(schema_name: str, binding_by_field: Mapping[str, Any] | None):
    """Bind a closed compact candidate binding so serving queries skip view token joins."""
    active = (schema_name, binding_by_field) if isinstance(binding_by_field, Mapping) else None
    token = _COMPACT_SERVING_BINDING.set(active)
    try:
        yield
    finally:
        _COMPACT_SERVING_BINDING.reset(token)


def is_compact_resource_view(binding_by_field: Mapping[str, Any] | None, root: str) -> bool:
    """Report whether root is a compact SQL view backed by dedicated alias tables."""
    if not isinstance(binding_by_field, Mapping):
        return False
    if binding_by_field.get("contract") != generic_storage.NAMED_COMPACT_CONTRACT:
        return False
    tables = binding_by_field.get("tables")
    if not isinstance(tables, Mapping):
        return False
    if root == generic_storage.RESOURCE:
        return "resource_output_aliases" in tables
    if root == "resource_input":
        return "resource_aliases" in tables
    return False


def compact_identity_relation(schema_name: str, binding_by_field: Mapping[str, Any]) -> str:
    """Return the compact output alias table when present, otherwise the resource relation."""
    tables = binding_by_field["tables"]
    root = (
        "resource_output_aliases"
        if is_compact_resource_view(binding_by_field, generic_storage.RESOURCE)
        else generic_storage.RESOURCE
    )
    table = tables[root]
    return storage_relation(table.get("schema", schema_name), table["name"])


def _bound_serving_storage(resource_ref: str):
    active = _COMPACT_SERVING_BINDING.get()
    if active is None:
        return None
    schema_name, binding = active
    if not is_compact_resource_view(binding, generic_storage.RESOURCE):
        return None
    resource = binding["tables"][generic_storage.RESOURCE]
    if resource_ref == storage_relation(resource.get("schema", schema_name), resource["name"]):
        return active
    return None


def compact_serving_identity_relation(resource_ref: str) -> str:
    """Resolve a bound compact resource view to its output alias table for ID-only reads."""
    active = _bound_serving_storage(resource_ref)
    return compact_identity_relation(*active) if active else resource_ref


def _compact_serving_body(schema_name, binding):
    """Select the stored JSON body for a resource without restoring unrelated fields."""
    tables = binding["tables"]
    payload_format = binding.get("payload_format")
    if payload_format not in (compact_payload.SHARED_BODY_FORMAT, compact_payload.COMPACT_V2_FORMAT):
        return None
    if compact_layout.SHARED_BODY_ROOT not in tables:
        return None
    shared = tables[compact_layout.SHARED_BODY_ROOT]
    shared_bodies = storage_relation(shared.get("schema", schema_name), shared["name"])
    aliases = compact_identity_relation(schema_name, binding)
    from_aliases = f"FROM {aliases} AS a JOIN target_dataset AS dataset ON dataset.dataset_id = a.dataset_id "
    if payload_format == compact_payload.COMPACT_V2_FORMAT:
        return "sb.bodies[a.shared_body_ordinal + 1]", (
            f"{from_aliases} JOIN {shared_bodies} AS sb ON "
            "(sb.dataset_id, sb.shared_block_ordinal) = (a.dataset_id, a.shared_block_ordinal)"
        )
    if "resource_body_blocks" not in tables:
        return None
    blocks = tables["resource_body_blocks"]
    body_blocks = storage_relation(blocks.get("schema", schema_name), blocks["name"])
    return "d.payload", (
        f"{from_aliases} JOIN {body_blocks} AS b ON "
        "(b.dataset_id, b.batch_ordinal, b.block_ordinal) = (a.dataset_id, a.batch_ordinal, a.block_ordinal) "
        f"JOIN {shared_bodies} AS d ON d.dataset_id = a.dataset_id "
        "AND d.body_hash = decode((b.bodies -> a.body_ordinal) ->> 'body_hash', 'hex')"
    )


def network_plan_reference_source(resource_ref: str) -> str:
    """Read plan network references, decoding each distinct compact token list once."""
    fallback = (
        "SELECT resource.resource_id AS insurance_plan_resource_id, "
        f"resource.payload_json::jsonb -> 'network_refs' AS refs FROM {resource_ref} AS resource "
        "JOIN target_dataset AS dataset ON dataset.dataset_id = resource.dataset_id "
        "WHERE resource.resource_type = 'InsurancePlan'"
    )
    active = _bound_serving_storage(resource_ref)
    if active is None or (body_source := _compact_serving_body(*active)) is None:
        return fallback
    schema_name, binding = active
    body, from_body = body_source
    tables = binding["tables"]
    if compact_layout.REFERENCE_TOKENS_ROOT not in tables:
        return fallback
    tokens = tables[compact_layout.REFERENCE_TOKENS_ROOT]
    token_relation = storage_relation(tokens.get("schema", schema_name), tokens["name"])
    token_ids = "d.network_token_ids"
    set_available = ""
    if binding["payload_format"] == compact_payload.COMPACT_V2_FORMAT:
        sets = tables["resource_reference_sets"]
        set_relation = storage_relation(sets.get("schema", schema_name), sets["name"])
        from_body += f" LEFT JOIN {set_relation} ns ON (ns.dataset_id, ns.set_id) = (a.dataset_id, a.network_set_id)"
        token_ids = "ns.token_ids"
        set_available = " AND (a.network_field_state <> 2 OR ns.set_id IS NOT NULL)"
    return f"""
        WITH plans AS MATERIALIZED (
            SELECT a.resource_id, {body}::jsonb -> 'network_refs' AS raw_refs, {token_ids} AS ids
              {from_body} WHERE a.resource_type = 'InsurancePlan' AND {body} IS NOT NULL {set_available}
        ), decoded_lists AS MATERIALIZED (
            SELECT lists.ids, jsonb_agg(token.reference_text ORDER BY item.ordinal) AS refs
              FROM (SELECT DISTINCT ids FROM plans WHERE cardinality(ids) > 0) lists
             CROSS JOIN LATERAL unnest(lists.ids) WITH ORDINALITY AS item(token_id, ordinal)
              JOIN {token_relation} token ON token.dataset_id = :dataset_id AND token.token_id = item.token_id
             GROUP BY lists.ids HAVING count(*) = cardinality(lists.ids)
        )
        SELECT plan.resource_id AS insurance_plan_resource_id,
               CASE WHEN plan.ids IS NULL THEN plan.raw_refs
                    WHEN cardinality(plan.ids) = 0 THEN '[]'::jsonb ELSE decoded.refs END AS refs
          FROM plans plan LEFT JOIN decoded_lists decoded ON decoded.ids = plan.ids
         WHERE coalesce(cardinality(plan.ids), 0) = 0 OR decoded.refs IS NOT NULL
    """


def compact_affiliation_org_source_ctes(dataset_ref: str, resource_ref: str, root_filter: str) -> str | None:
    """Build affiliation source CTEs directly from compact alias/shared-body heaps."""
    active = _bound_serving_storage(resource_ref)
    if active is None or (body_source := _compact_serving_body(*active)) is None:
        return None
    output_aliases = compact_identity_relation(*active)
    body, from_body = body_source
    affiliations_sql = (
        f"SELECT a.resource_id AS affiliation_resource_id, {body}::jsonb -> 'participating_organization_ref' "
        f"AS reference_json {from_body} WHERE a.resource_type = 'OrganizationAffiliation' AND {body} IS NOT NULL"
    )
    return f"""
        WITH target_dataset AS MATERIALIZED (
            SELECT dataset_id, COALESCE(acquisition_root_run_id, import_run_id) AS acquisition_root_run_id
              FROM {dataset_ref} WHERE dataset_id = :dataset_id {root_filter}
        ), affiliations AS MATERIALIZED (
            {affiliations_sql}
        ), organization_ids AS MATERIALIZED (
            SELECT a.resource_id FROM {output_aliases} AS a
              JOIN target_dataset AS dataset ON dataset.dataset_id = a.dataset_id
             WHERE a.resource_type = 'Organization'
        ), normalized_affiliations AS MATERIALIZED (
            SELECT affiliation_resource_id,
                   CASE WHEN jsonb_typeof(reference_json) = 'string'
                        THEN NULLIF(BTRIM(reference_json #>> '{{}}'), '') ELSE NULL END AS reference_text,
                   CASE WHEN reference_json IS NULL OR reference_json = 'null'::jsonb
                          OR (jsonb_typeof(reference_json) = 'string'
                              AND NULLIF(BTRIM(reference_json #>> '{{}}'), '') IS NULL)
                        THEN true ELSE false END AS empty_reference,
                   CASE WHEN reference_json IS NOT NULL AND reference_json <> 'null'::jsonb
                         AND jsonb_typeof(reference_json) <> 'string'
                        THEN true ELSE false END AS malformed_reference
              FROM affiliations
        )
    """


_REQUIRED_TABLE_ROOTS = (
    generic_storage.RESOURCE,
    "resource_output_aliases",
    "resource_body_blocks",
    "resource_reference_sets",
    compact_layout.SHARED_BODY_ROOT,
    compact_layout.REFERENCE_TOKENS_ROOT,
)


def _encode_json_value(value: Any) -> str:
    if orjson is not None:
        return orjson.dumps(value).decode()
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _splice_json_objects(left_text: str, right_text: str) -> str:
    if right_text == "{}":
        return left_text
    if left_text == "{}":
        return right_text
    return f"{left_text[:-1]},{right_text[1:]}"


def _store_bounded(cache_by_id: dict[int, str], key: int, value: str, max_entries: int) -> None:
    if len(cache_by_id) >= max_entries:
        cache_by_id.clear()
    cache_by_id[key] = value


def _encode_token_list(token_ids: list[int] | None, token_json_by_id: Mapping[int, str]) -> str | None:
    if token_ids is None:
        return None
    try:
        encoded_items = ",".join(map(token_json_by_id.__getitem__, token_ids))
    except KeyError:
        return None
    return f"[{encoded_items}]"


def _has_appended_token_field(
    parts: list[str],
    field_name: str,
    field_state: int,
    token_ids: list[int] | None,
    token_json_by_id: Mapping[int, str],
) -> bool:
    if field_state == 0:
        return True
    if field_state == 1:
        parts.append(f'"{field_name}":null')
        return True
    encoded = _encode_token_list(token_ids, token_json_by_id)
    if encoded is None:
        return False
    parts.append(f'"{field_name}":{encoded}')
    return True


def _encode_v1_service_refs(canonical_refs: list[Any] | None, fallback_refs: list[str] | None) -> str:
    if canonical_refs is not None:
        formatted_refs = [
            f"HealthcareService/{ref.hex}" if hasattr(ref, "hex") else f"HealthcareService/{str(ref).replace('-', '')}"
            for ref in canonical_refs
        ]
        return _encode_json_value(formatted_refs)
    return _encode_json_value(fallback_refs)


@dataclass(frozen=True)
class CompactResourceReader:
    """Read compact prepared outputs without per-row SQL reference-token lookups."""

    schema_name: str
    resource_name: str
    dataset_id: str
    is_v2: bool
    output_aliases: str
    body_blocks: str
    shared_bodies: str
    reference_sets: str
    token_json_by_id: Mapping[int, str]
    token_text_by_id: Mapping[int, str] | None = None
    native_verifier: Any | None = None
    tokens_relation: str | None = None
    max_cached_tokens: int = MAX_IN_MEMORY_REFERENCE_TOKENS
    _url_prefix_by_id: dict[int, str] = field(default_factory=dict, repr=False, compare=False)
    _encoded_set_by_id: dict[int, str] = field(default_factory=dict, repr=False, compare=False)
    _cache_lock: asyncio.Lock = field(default_factory=asyncio.Lock, repr=False, compare=False)

    def has_native_verifier(self) -> bool:
        """Report whether a native Rust compact verifier is attached for this layout."""
        if self.native_verifier is None:
            return False
        return (not self.is_v2) or bool(self.native_verifier.has_sets())

    def has_native_v2_sets(self) -> bool:
        """Report whether compact-v2 reference sets are loaded in the native Rust verifier."""
        return self.is_v2 and self.native_verifier is not None and bool(self.native_verifier.has_sets())

    def is_matching_target(self, dataset_id: str, resource_relation: tuple[str, str] | None) -> bool:
        """Report whether this reader targets the requested dataset and output relation."""
        if self.dataset_id != dataset_id:
            return False
        return resource_relation is None or resource_relation == (self.schema_name, self.resource_name)

    def _v2_native_query_skeleton(self) -> tuple[str, str]:
        select_from = (
            "SELECT a.dataset_id,a.resource_type,a.resource_id,a.payload_hash,"
            "a.acquired_resource_sha256,a.restore_resource_id,a.url_prefix_token_id,"
            "a.url_restore_mask,a.service_field_state,a.network_field_state,"
            "a.service_set_id,a.network_set_id,"
            "sb.bodies[a.shared_body_ordinal + 1] AS payload_text,"
            "CASE WHEN a.block_ordinal<0 THEN '{}' ELSE pb.bodies[a.body_ordinal + 1] END AS provenance_json "
            f"FROM {self.output_aliases} a "
            f"JOIN {self.shared_bodies} sb "
            "ON (sb.dataset_id,sb.shared_block_ordinal)=(a.dataset_id,a.shared_block_ordinal) "
            f"LEFT JOIN {self.body_blocks} pb "
            "ON a.block_ordinal>=0 AND (pb.dataset_id,pb.batch_ordinal,pb.block_ordinal)"
            "=(a.dataset_id,a.batch_ordinal,a.block_ordinal)"
        )
        integrity_where = (
            "sb.bodies[a.shared_body_ordinal + 1] IS NOT NULL "
            "AND (a.block_ordinal<0 OR (pb.block_ordinal IS NOT NULL "
            "AND pb.bodies[a.body_ordinal + 1] IS NOT NULL)) "
            "AND (a.url_restore_mask=0 OR a.url_prefix_token_id IS NOT NULL)"
        )
        return select_from, integrity_where

    def _query_skeleton(self) -> tuple[str, str]:
        if self.has_native_v2_sets():
            return self._v2_native_query_skeleton()
        if self.is_v2:
            select_from = (
                "SELECT a.dataset_id,a.resource_type,a.resource_id,a.payload_hash,"
                "a.acquired_resource_sha256,a.restore_resource_id,a.url_prefix_token_id,"
                "a.url_restore_mask,a.service_field_state,a.network_field_state,"
                "a.service_set_id,a.network_set_id,"
                "sb.bodies[a.shared_body_ordinal + 1] AS payload_text,"
                "CASE WHEN a.block_ordinal<0 THEN '{}' ELSE pb.bodies[a.body_ordinal + 1] END AS provenance_json,"
                "ss.token_ids AS service_token_ids,ns.token_ids AS network_token_ids "
                f"FROM {self.output_aliases} a "
                f"JOIN {self.shared_bodies} sb "
                "ON (sb.dataset_id,sb.shared_block_ordinal)=(a.dataset_id,a.shared_block_ordinal) "
                f"LEFT JOIN {self.body_blocks} pb "
                "ON a.block_ordinal>=0 AND (pb.dataset_id,pb.batch_ordinal,pb.block_ordinal)"
                "=(a.dataset_id,a.batch_ordinal,a.block_ordinal) "
                f"LEFT JOIN {self.reference_sets} ss "
                "ON a.service_field_state=2 AND (ss.dataset_id,ss.set_id)=(a.dataset_id,a.service_set_id) "
                f"LEFT JOIN {self.reference_sets} ns "
                "ON a.network_field_state=2 AND (ns.dataset_id,ns.set_id)=(a.dataset_id,a.network_set_id)"
            )
            integrity_where = (
                "sb.bodies[a.shared_body_ordinal + 1] IS NOT NULL "
                "AND (a.block_ordinal<0 OR (pb.block_ordinal IS NOT NULL "
                "AND pb.bodies[a.body_ordinal + 1] IS NOT NULL)) "
                "AND (a.url_restore_mask=0 OR a.url_prefix_token_id IS NOT NULL) "
                "AND (a.service_field_state<>2 OR (ss.set_id IS NOT NULL "
                "AND array_position(ss.token_ids,NULL) IS NULL)) "
                "AND (a.network_field_state<>2 OR (ns.set_id IS NOT NULL "
                "AND array_position(ns.token_ids,NULL) IS NULL))"
            )
            return select_from, integrity_where
        select_from = (
            "SELECT a.dataset_id,a.resource_type,a.resource_id,a.payload_hash,"
            "a.acquired_resource_sha256,a.restore_resource_id,a.service_field_state,"
            "(b.bodies->a.body_ordinal)->>'provenance_json' AS provenance_json,"
            "d.payload::text AS payload_text,d.network_field_state,d.network_token_ids,"
            "s.canonical_refs,s.fallback_refs "
            f"FROM {self.output_aliases} a "
            f"JOIN {self.body_blocks} b "
            "ON (b.dataset_id,b.batch_ordinal,b.block_ordinal)=(a.dataset_id,a.batch_ordinal,a.block_ordinal) "
            f"LEFT JOIN {self.reference_sets} s "
            "ON (s.dataset_id,s.set_hash)=(a.dataset_id,a.service_set_hash) "
            f"JOIN {self.shared_bodies} d "
            "ON d.dataset_id=a.dataset_id "
            "AND d.body_hash=decode((b.bodies->a.body_ordinal)->>'body_hash','hex')"
        )
        integrity_where = (
            "d.payload IS NOT NULL "
            "AND ((b.bodies->a.body_ordinal)->>'provenance_json') IS NOT NULL "
            "AND (a.service_field_state<>2 OR s.set_hash IS NOT NULL) "
            "AND (d.network_field_state<>2 OR (d.network_token_ids IS NOT NULL "
            "AND array_position(d.network_token_ids,NULL) IS NULL))"
        )
        return select_from, integrity_where

    def range_page_sql(self, *, has_lower: bool, has_upper: bool) -> str:
        """Build one single-family COLLATE C keyset page query."""
        select_from, integrity_where = self._query_skeleton()
        clauses = ["a.dataset_id=$1", 'a.resource_type COLLATE "C"=$2::text COLLATE "C"']
        param_index = 3
        if has_lower:
            clauses.append(f'a.resource_id COLLATE "C">${param_index}::text COLLATE "C"')
            param_index += 1
        if has_upper:
            clauses.append(f'a.resource_id COLLATE "C"<=${param_index}::text COLLATE "C"')
            param_index += 1
        clauses.append(integrity_where)
        return (
            f"{select_from} WHERE "
            + " AND ".join(clauses)
            + f' ORDER BY a.resource_id COLLATE "C" LIMIT ${param_index}'
        )

    def dataset_page_sql(self, *, has_cursor: bool) -> str:
        """Build one full-dataset ordered keyset page query matching _endpoint_dataset_hash_page_sql."""
        select_from, integrity_where = self._query_skeleton()
        clauses = ["a.dataset_id=$1", "a.resource_type NOT LIKE 'LU:%:pass:%'"]
        param_index = 2
        if has_cursor:
            clauses.append(
                f'(a.resource_type COLLATE "C",a.resource_id COLLATE "C")>'
                f'(${param_index}::text COLLATE "C",${param_index + 1}::text COLLATE "C")'
            )
            param_index += 2
        clauses.append(integrity_where)
        return (
            f"{select_from} WHERE "
            + " AND ".join(clauses)
            + f' ORDER BY a.resource_type COLLATE "C",a.resource_id COLLATE "C" LIMIT ${param_index}'
        )

    def _resolve_url_prefix(self, token_id: int | None) -> str | None:
        if token_id is None:
            return None
        if self.token_text_by_id is not None:
            return self.token_text_by_id.get(token_id)
        cached = self._url_prefix_by_id.get(token_id)
        if cached is not None:
            return cached
        encoded = self.token_json_by_id.get(token_id)
        if encoded is None:
            return None
        decoded = str(json.loads(encoded))
        _store_bounded(self._url_prefix_by_id, token_id, decoded, _MAX_URL_PREFIX_CACHE_ENTRIES)
        return decoded

    def _has_appended_v2_token_field(
        self,
        parts: list[str],
        field_name: str,
        field_state: int,
        set_id: int | None,
        token_ids: list[int] | None,
    ) -> bool:
        if field_state == 0:
            return True
        if field_state == 1:
            parts.append(f'"{field_name}":null')
            return True
        if token_ids is None:
            return False
        encoded = self._encoded_set_by_id.get(set_id) if set_id is not None else None
        if encoded is None:
            encoded = _encode_token_list(token_ids, self.token_json_by_id)
            if encoded is None:
                return False
            if set_id is not None:
                _store_bounded(self._encoded_set_by_id, set_id, encoded, _MAX_ENCODED_SET_CACHE_ENTRIES)
        parts.append(f'"{field_name}":{encoded}')
        return True

    def _resolve_v2_token_ids(
        self, raw_record: Mapping[str, Any], field_state: int, set_id: int | None, column_name: str
    ) -> list[int] | None:
        if field_state != 2:
            return None
        if column_name in raw_record:
            return raw_record[column_name]
        if set_id is None or self.native_verifier is None:
            return None
        return self.native_verifier.get_set_token_ids(set_id)

    def _v2_addition_parts(self, raw_record: Mapping[str, Any]) -> list[str] | None:
        parts: list[str] = []
        resource_id = raw_record["resource_id"]
        if raw_record["restore_resource_id"]:
            parts.append(f'"resource_id":{_encode_json_value(resource_id)}')
        url_mask = raw_record["url_restore_mask"]
        if url_mask:
            prefix = self._resolve_url_prefix(raw_record["url_prefix_token_id"])
            if prefix is None:
                return None
            encoded_url = _encode_json_value(f"{prefix}/{raw_record['resource_type']}/{resource_id}")
            if url_mask & 1:
                parts.append(f'"resource_url":{encoded_url}')
            if url_mask & 2:
                parts.append(f'"fhir_self_url":{encoded_url}')
        service_set_id = raw_record["service_set_id"] if "service_set_id" in raw_record else None
        network_set_id = raw_record["network_set_id"] if "network_set_id" in raw_record else None
        service_state = raw_record["service_field_state"]
        network_state = raw_record["network_field_state"]
        is_service_ok = self._has_appended_v2_token_field(
            parts,
            "healthcare_service_refs",
            service_state,
            service_set_id,
            self._resolve_v2_token_ids(raw_record, service_state, service_set_id, "service_token_ids"),
        )
        is_network_ok = is_service_ok and self._has_appended_v2_token_field(
            parts,
            "network_refs",
            network_state,
            network_set_id,
            self._resolve_v2_token_ids(raw_record, network_state, network_set_id, "network_token_ids"),
        )
        return parts if is_network_ok else None

    def _v1_addition_parts(self, raw_record: Mapping[str, Any]) -> list[str] | None:
        parts: list[str] = []
        if raw_record["restore_resource_id"]:
            parts.append(f'"resource_id":{_encode_json_value(raw_record["resource_id"])}')
        service_state = raw_record["service_field_state"]
        if service_state == 1:
            parts.append('"healthcare_service_refs":null')
        elif service_state == 2:
            encoded_services = _encode_v1_service_refs(raw_record["canonical_refs"], raw_record["fallback_refs"])
            parts.append(f'"healthcare_service_refs":{encoded_services}')
        is_network_ok = _has_appended_token_field(
            parts,
            "network_refs",
            raw_record["network_field_state"],
            raw_record["network_token_ids"],
            self.token_json_by_id,
        )
        return parts if is_network_ok else None

    def assemble_row(self, raw_record: Mapping[str, Any], *, payload_key: str) -> dict[str, Any] | None:
        """Assemble one resource row identically to the compact output view."""
        parts = self._v2_addition_parts(raw_record) if self.is_v2 else self._v1_addition_parts(raw_record)
        if parts is None:
            return None
        body_text = _splice_json_objects(raw_record["payload_text"], raw_record["provenance_json"])
        payload_text = _splice_json_objects(body_text, "{" + ",".join(parts) + "}") if parts else body_text
        return {
            "dataset_id": raw_record["dataset_id"],
            "resource_type": raw_record["resource_type"],
            "resource_id": raw_record["resource_id"],
            "payload_hash": raw_record["payload_hash"],
            "acquired_resource_sha256": raw_record["acquired_resource_sha256"],
            payload_key: payload_text,
        }

    def assemble_batch(self, raw_records: list[Any], *, payload_key: str) -> list[dict[str, Any]]:
        """Assemble a batch of compact SQL rows into view-equivalent resource mappings."""
        materialized_rows: list[dict[str, Any]] = []
        for raw_record in raw_records:
            assembled_row = self.assemble_row(raw_record, payload_key=payload_key)
            if assembled_row is not None:
                materialized_rows.append(assembled_row)
        return materialized_rows

    async def fetch_raw_range_page(
        self,
        driver: Any,
        resource_type: str,
        lower_id: str | None,
        upper_id: str | None,
        limit: int,
    ) -> tuple[list[Any], str | None, int]:
        """Fetch one raw compact single-family keyset page without assembling JSON in Python."""
        query = self.range_page_sql(has_lower=lower_id is not None, has_upper=upper_id is not None)
        query_args: list[Any] = [self.dataset_id, resource_type]
        if lower_id is not None:
            query_args.append(lower_id)
        if upper_id is not None:
            query_args.append(upper_id)
        query_args.append(limit)
        raw_entries = await driver.fetch(query, *query_args)
        if not raw_entries:
            return [], None, 0
        return raw_entries, raw_entries[-1]["resource_id"], len(raw_entries)

    async def fetch_raw_dataset_page(
        self,
        driver: Any,
        after_type: str | None,
        after_id: str | None,
        limit: int,
    ) -> tuple[list[Any], tuple[str, str] | None, int]:
        """Fetch one raw compact full-dataset keyset page without assembling JSON in Python."""
        has_cursor = after_type is not None
        query = self.dataset_page_sql(has_cursor=has_cursor)
        query_args: list[Any] = [self.dataset_id]
        if has_cursor:
            query_args.extend((after_type, after_id))
        query_args.append(limit)
        raw_entries = await driver.fetch(query, *query_args)
        if not raw_entries:
            return [], None, 0
        last_entry = raw_entries[-1]
        return raw_entries, (last_entry["resource_type"], last_entry["resource_id"]), len(raw_entries)

    def verify_raw_page_native(
        self, raw_entries: list[Any], resource_hash_contract: str | None
    ) -> tuple[list[tuple[str, bytes, int]], list[int]]:
        """Verify raw compact SQL entries directly in Rust without Python JSON assembly."""
        if self.is_v2:
            compact_tuples = [
                (
                    entry["resource_type"],
                    entry["resource_id"],
                    entry["payload_hash"],
                    entry["payload_text"],
                    entry["provenance_json"],
                    (1 if entry["acquired_resource_sha256"] is not None else 0)
                    | (2 if entry["restore_resource_id"] else 0)
                    | ((int(entry["url_restore_mask"]) & 3) << 2)
                    | ((int(entry["service_field_state"]) & 3) << 4)
                    | ((int(entry["network_field_state"]) & 3) << 6),
                    entry["url_prefix_token_id"],
                    entry["service_set_id"],
                    entry["network_set_id"],
                )
                for entry in raw_entries
            ]
            return self.native_verifier.verify_v2_page(compact_tuples, resource_hash_contract)
        compact_tuples = [
            (
                entry["resource_type"],
                entry["resource_id"],
                entry["payload_hash"],
                entry["payload_text"],
                entry["provenance_json"],
                (1 if entry["acquired_resource_sha256"] is not None else 0)
                | (2 if entry["restore_resource_id"] else 0)
                | ((int(entry["service_field_state"]) & 3) << 4)
                | ((int(entry["network_field_state"]) & 3) << 6),
                [str(uuid_val) for uuid_val in entry["canonical_refs"]]
                if entry["canonical_refs"] is not None
                else None,
                list(entry["fallback_refs"]) if entry["fallback_refs"] is not None else None,
                list(entry["network_token_ids"]) if entry["network_token_ids"] is not None else None,
            )
            for entry in raw_entries
        ]
        return self.native_verifier.verify_v1_page(compact_tuples, resource_hash_contract)

    def assemble_fallback_rows(
        self, raw_entries: list[Any], fallback_indices: list[int], *, payload_key: str
    ) -> list[dict[str, Any]]:
        """Assemble only the rows flagged for Python fallback verification."""
        fallback_rows: list[dict[str, Any]] = []
        for idx in fallback_indices:
            assembled = self.assemble_row(raw_entries[idx], payload_key=payload_key)
            if assembled is not None:
                fallback_rows.append(assembled)
        return fallback_rows

    def _record_token_ids(self, raw_record: Mapping[str, Any]) -> set[int]:
        referenced_ids: set[int] = set()
        if self.is_v2 and raw_record["url_restore_mask"]:
            prefix_token_id = raw_record["url_prefix_token_id"]
            if prefix_token_id is not None:
                referenced_ids.add(prefix_token_id)
        token_lists = (
            (
                raw_record["service_token_ids"] if raw_record["service_field_state"] == 2 else None,
                raw_record["network_token_ids"] if raw_record["network_field_state"] == 2 else None,
            )
            if self.is_v2
            else (raw_record["network_token_ids"] if raw_record["network_field_state"] == 2 else None,)
        )
        for token_ids in token_lists:
            if token_ids:
                referenced_ids.update(token_ids)
        return referenced_ids

    async def _fetch_token_subset(self, driver: Any, token_ids: list[int], chunk_size: int) -> dict[int, str]:
        fetched_by_id: dict[int, str] = {}
        step = max(1, chunk_size)
        for start in range(0, len(token_ids), step):
            token_entries = await driver.fetch(
                f"SELECT token_id,reference_text FROM {self.tokens_relation} "
                "WHERE dataset_id=$1 AND token_id=ANY($2::integer[])",
                self.dataset_id,
                token_ids[start : start + step],
            )
            for token_entry in token_entries:
                fetched_by_id[token_entry["token_id"]] = _encode_json_value(token_entry["reference_text"])
        return fetched_by_id

    async def _assemble_oversized_row(
        self, driver: Any, raw_record: Mapping[str, Any], row_token_ids: set[int], *, payload_key: str
    ) -> dict[str, Any] | None:
        chunk_cap = max(1, self.max_cached_tokens)
        row_tokens_by_id = {
            token_id: self.token_json_by_id[token_id] for token_id in row_token_ids if token_id in self.token_json_by_id
        }
        missing_ids = sorted(row_token_ids.difference(row_tokens_by_id))
        if missing_ids:
            row_tokens_by_id.update(await self._fetch_token_subset(driver, missing_ids, chunk_cap))
        transient_reader = CompactResourceReader(
            schema_name=self.schema_name,
            resource_name=self.resource_name,
            dataset_id=self.dataset_id,
            is_v2=self.is_v2,
            output_aliases=self.output_aliases,
            body_blocks=self.body_blocks,
            shared_bodies=self.shared_bodies,
            reference_sets=self.reference_sets,
            token_json_by_id=row_tokens_by_id,
        )
        return transient_reader.assemble_row(raw_record, payload_key=payload_key)

    async def _flush_paged_subbatch(
        self, driver: Any, subbatch_records: list[Any], subbatch_token_ids: set[int], *, payload_key: str
    ) -> list[dict[str, Any]]:
        cap = max(1, self.max_cached_tokens)
        async with self._cache_lock:
            missing_ids = sorted(subbatch_token_ids.difference(self.token_json_by_id))
            if missing_ids:
                if len(self.token_json_by_id) + len(missing_ids) > cap:
                    self.token_json_by_id.clear()
                    self._url_prefix_by_id.clear()
                    self._encoded_set_by_id.clear()
                    missing_ids = sorted(subbatch_token_ids)
                fetched_by_id = await self._fetch_token_subset(driver, missing_ids, cap)
                self.token_json_by_id.update(fetched_by_id)
            return self.assemble_batch(subbatch_records, payload_key=payload_key)

    async def _assemble_paged_batch(
        self, driver: Any, raw_records: list[Any], *, payload_key: str
    ) -> list[dict[str, Any]]:
        if self.tokens_relation is None or not isinstance(self.token_json_by_id, dict):
            return self.assemble_batch(raw_records, payload_key=payload_key)
        cap = max(1, self.max_cached_tokens)
        assembled_entries: list[dict[str, Any]] = []
        pending_records: list[Any] = []
        subbatch_token_ids: set[int] = set()
        for raw_record in raw_records:
            row_token_ids = self._record_token_ids(raw_record)
            if len(row_token_ids) > cap:
                if pending_records:
                    assembled_entries.extend(
                        await self._flush_paged_subbatch(
                            driver, pending_records, subbatch_token_ids, payload_key=payload_key
                        )
                    )
                    pending_records, subbatch_token_ids = [], set()
                oversized_entry = await self._assemble_oversized_row(
                    driver, raw_record, row_token_ids, payload_key=payload_key
                )
                if oversized_entry is not None:
                    assembled_entries.append(oversized_entry)
                continue
            new_token_count = sum(1 for token_id in row_token_ids if token_id not in subbatch_token_ids)
            if pending_records and len(subbatch_token_ids) + new_token_count > cap:
                assembled_entries.extend(
                    await self._flush_paged_subbatch(
                        driver, pending_records, subbatch_token_ids, payload_key=payload_key
                    )
                )
                pending_records, subbatch_token_ids = [], set()
            pending_records.append(raw_record)
            subbatch_token_ids.update(row_token_ids)
        if pending_records:
            assembled_entries.extend(
                await self._flush_paged_subbatch(driver, pending_records, subbatch_token_ids, payload_key=payload_key)
            )
        return assembled_entries

    async def fetch_range_page(
        self,
        driver: Any,
        resource_type: str,
        lower_id: str | None,
        upper_id: str | None,
        limit: int,
        *,
        payload_key: str,
    ) -> tuple[list[dict[str, Any]], str | None, int]:
        """Fetch and assemble one bounded single-family keyset page."""
        raw_records, next_cursor_id, raw_count = await self.fetch_raw_range_page(
            driver, resource_type, lower_id, upper_id, limit
        )
        if raw_count == 0:
            return [], None, 0
        assembled = await self._assemble_paged_batch(driver, raw_records, payload_key=payload_key)
        return assembled, next_cursor_id, raw_count

    async def fetch_dataset_page(
        self,
        driver: Any,
        after_type: str | None,
        after_id: str | None,
        limit: int,
        *,
        payload_key: str,
    ) -> tuple[list[dict[str, Any]], tuple[str, str] | None, int]:
        """Fetch and assemble one bounded full-dataset ordered keyset page."""
        raw_records, next_cursor, raw_count = await self.fetch_raw_dataset_page(driver, after_type, after_id, limit)
        if raw_count == 0:
            return [], None, 0
        assembled = await self._assemble_paged_batch(driver, raw_records, payload_key=payload_key)
        return assembled, next_cursor, raw_count


def _native_compact_verifier_class() -> Any | None:
    try:
        from ptg2_address_canon import CompactContentVerifier
    except ImportError:
        return None
    return CompactContentVerifier


async def _fetch_token_json_by_id(
    connection: Any,
    tokens_relation: str,
    dataset_id: str,
    max_tokens: int,
    batch_size: int,
    *,
    native_verifier: Any | None = None,
) -> dict[int, str] | None:
    effective_batch_size = max(1, int(batch_size))
    token_json_by_id: dict[int, str] = {}
    after_token_id: int | None = None
    while True:
        batch_limit = min(effective_batch_size, max_tokens + 1 - len(token_json_by_id))
        if after_token_id is None:
            token_rows = await connection.fetch(
                f"SELECT token_id,reference_text FROM {tokens_relation} WHERE dataset_id=$1 ORDER BY token_id LIMIT $2",
                dataset_id,
                batch_limit,
            )
        else:
            token_rows = await connection.fetch(
                f"SELECT token_id,reference_text FROM {tokens_relation} "
                "WHERE dataset_id=$1 AND token_id>$2 ORDER BY token_id LIMIT $3",
                dataset_id,
                after_token_id,
                batch_limit,
            )
        if not token_rows:
            return token_json_by_id
        if len(token_json_by_id) + len(token_rows) > max_tokens:
            return None
        native_pairs: list[tuple[int, str]] | None = [] if native_verifier is not None else None
        for token_row in token_rows:
            tid = token_row["token_id"]
            ref_text = token_row["reference_text"]
            token_json_by_id[tid] = _encode_json_value(ref_text)
            if native_pairs is not None:
                native_pairs.append((tid, ref_text))
        if native_pairs:
            native_verifier.add_tokens(native_pairs)
        if len(token_rows) < batch_limit:
            return token_json_by_id
        after_token_id = token_rows[-1]["token_id"]


def is_compact_v2_binding(binding_by_field: Mapping[str, Any] | None) -> bool:
    """Report whether the storage binding uses compact-v2 with reference-set indirection."""
    return (
        isinstance(binding_by_field, Mapping)
        and binding_by_field.get("payload_format") == compact_payload.COMPACT_V2_FORMAT
    )


async def load_shard_rebuild_reader(
    connection: Any, schema_name: str, binding_by_field: Mapping[str, Any] | None, dataset_id: str
) -> CompactResourceReader | None:
    """Load the compact reader for proof-shard rebuilds, enabling native sets only for compact-v2."""
    return await load_compact_resource_reader(
        connection,
        schema_name,
        binding_by_field,
        dataset_id,
        include_native_verifier=is_compact_v2_binding(binding_by_field),
    )


async def _has_loaded_native_reference_sets(
    connection: Any,
    sets_relation: str,
    dataset_id: str,
    native_verifier: Any,
    *,
    max_sets: int = MAX_IN_MEMORY_REFERENCE_SETS,
    max_entries: int = MAX_IN_MEMORY_REFERENCE_SET_ENTRIES,
    batch_size: int = _SET_LOAD_BATCH_SIZE,
) -> bool:
    """Keyset-load compact-v2 reference sets into the Rust verifier within strict bounds."""
    totals = await connection.fetch(
        f"SELECT count(*) AS set_count, COALESCE(sum(cardinality(token_ids)), 0) AS entry_count "
        f"FROM {sets_relation} WHERE dataset_id=$1",
        dataset_id,
    )
    if not totals or int(totals[0]["set_count"]) > max_sets or int(totals[0]["entry_count"]) > max_entries:
        return False
    effective_batch = max(1, int(batch_size))
    loaded_sets = 0
    loaded_entries = 0
    after_set_id: int | None = None
    while True:
        batch_limit = min(effective_batch, max_sets + 1 - loaded_sets)
        if after_set_id is None:
            set_entries = await connection.fetch(
                f"SELECT set_id,token_ids FROM {sets_relation} WHERE dataset_id=$1 ORDER BY set_id LIMIT $2",
                dataset_id,
                batch_limit,
            )
        else:
            set_entries = await connection.fetch(
                f"SELECT set_id,token_ids FROM {sets_relation} "
                "WHERE dataset_id=$1 AND set_id>$2 ORDER BY set_id LIMIT $3",
                dataset_id,
                after_set_id,
                batch_limit,
            )
        if not set_entries:
            native_verifier.add_reference_sets([])
            return True
        loaded_sets += len(set_entries)
        if loaded_sets > max_sets:
            return False
        batch_pairs: list[tuple[int, list[int | None]]] = []
        expected_entries = 0
        for set_entry in set_entries:
            token_ids = list(set_entry["token_ids"])
            loaded_entries += len(token_ids)
            if loaded_entries > max_entries:
                return False
            expected_entries += len(token_ids)
            batch_pairs.append((set_entry["set_id"], token_ids))
        if native_verifier.add_reference_sets(batch_pairs) != expected_entries:
            return False
        if len(set_entries) < batch_limit:
            return True
        after_set_id = set_entries[-1]["set_id"]


async def load_compact_resource_reader(
    connection: Any,
    schema_name: str,
    binding_by_field: Mapping[str, Any] | None,
    dataset_id: str,
    *,
    max_tokens: int = MAX_IN_MEMORY_REFERENCE_TOKENS,
    batch_size: int = _TOKEN_LOAD_BATCH_SIZE,
    include_native_verifier: bool = False,
    allow_paged_tokens: bool = False,
) -> CompactResourceReader | None:
    """Load an in-memory reference-token map and optional Rust compact verifier."""
    if not isinstance(binding_by_field, Mapping) or not hasattr(connection, "fetch"):
        return None
    payload_format = binding_by_field.get("payload_format")
    if payload_format not in (compact_payload.SHARED_BODY_FORMAT, compact_payload.COMPACT_V2_FORMAT):
        return None
    tables_by_root = binding_by_field.get("tables")
    if not isinstance(tables_by_root, Mapping) or not all(root in tables_by_root for root in _REQUIRED_TABLE_ROOTS):
        return None
    verifier_cls = _native_compact_verifier_class() if include_native_verifier else None
    native_verifier = verifier_cls() if verifier_cls is not None else None
    tokens_relation = storage_relation(schema_name, tables_by_root[compact_layout.REFERENCE_TOKENS_ROOT]["name"])
    token_json_by_id = await _fetch_token_json_by_id(
        connection, tokens_relation, dataset_id, max_tokens, batch_size, native_verifier=native_verifier
    )
    paged_tokens_relation: str | None = None
    if token_json_by_id is None:
        if not allow_paged_tokens:
            return None
        token_json_by_id = {}
        paged_tokens_relation = tokens_relation
        native_verifier = None
    is_v2 = payload_format == compact_payload.COMPACT_V2_FORMAT
    sets_relation = storage_relation(schema_name, tables_by_root["resource_reference_sets"]["name"])
    if is_v2 and native_verifier is not None:
        if not await _has_loaded_native_reference_sets(connection, sets_relation, dataset_id, native_verifier):
            native_verifier = None
    return CompactResourceReader(
        schema_name=schema_name,
        resource_name=tables_by_root[generic_storage.RESOURCE]["name"],
        dataset_id=dataset_id,
        is_v2=is_v2,
        output_aliases=storage_relation(schema_name, tables_by_root["resource_output_aliases"]["name"]),
        body_blocks=storage_relation(schema_name, tables_by_root["resource_body_blocks"]["name"]),
        shared_bodies=storage_relation(schema_name, tables_by_root[compact_layout.SHARED_BODY_ROOT]["name"]),
        reference_sets=sets_relation,
        token_json_by_id=token_json_by_id,
        native_verifier=native_verifier,
        tokens_relation=paged_tokens_relation,
        max_cached_tokens=max_tokens,
    )


async def load_compact_edition_reader(
    connection: Any,
    schema_name: str,
    dataset_id: str,
    *,
    max_tokens: int = MAX_IN_MEMORY_REFERENCE_TOKENS,
    batch_size: int = _TOKEN_LOAD_BATCH_SIZE,
) -> CompactResourceReader | None:
    """Open a CompactResourceReader for a published compact edition, paging tokens when above cap."""
    if not hasattr(connection, "fetchrow") or not hasattr(connection, "fetch"):
        return None
    from process.provider_directory_compact_edition import compact_edition_tables

    tables = await compact_edition_tables(connection, schema_name)
    if tables is None or tables.shared_bodies is None or tables.reference_tokens is None:
        return None
    tokens_relation = tables.relation("reference_tokens")
    token_json_by_id = await _fetch_token_json_by_id(connection, tokens_relation, dataset_id, max_tokens, batch_size)
    paged_tokens_relation: str | None = None
    if token_json_by_id is None:
        token_json_by_id = {}
        paged_tokens_relation = tokens_relation
    return CompactResourceReader(
        schema_name=schema_name,
        resource_name=generic_storage.RESOURCE,
        dataset_id=dataset_id,
        is_v2=tables.is_v2,
        output_aliases=tables.relation("aliases"),
        body_blocks=tables.relation("body_blocks"),
        shared_bodies=tables.relation("shared_bodies"),
        reference_sets=tables.relation("reference_sets"),
        token_json_by_id=token_json_by_id,
        tokens_relation=paged_tokens_relation,
        max_cached_tokens=max_tokens,
    )


async def discover_family_ranges(
    connection: Any,
    index_relation: str,
    dataset_id: str,
    resource_scope: list[str],
    shard_rows: int,
) -> list[tuple[str, str | None, str | None]]:
    """Compute exact row_number() shard boundaries so parallel output is byte-identical."""
    boundary_sql = (
        "WITH numbered AS ("
        'SELECT resource_id,row_number() OVER (ORDER BY resource_id COLLATE "C") AS rn '
        f'FROM {index_relation} WHERE dataset_id=$1 AND resource_type COLLATE "C"=$2::text COLLATE "C") '
        "SELECT resource_id FROM numbered WHERE rn % $3 = 0 ORDER BY rn"
    )
    ranges: list[tuple[str, str | None, str | None]] = []
    for resource_type in resource_scope:
        boundary_rows = await connection.fetch(boundary_sql, dataset_id, resource_type, shard_rows)
        lower_id: str | None = None
        for row in boundary_rows:
            upper_id = row["resource_id"]
            ranges.append((resource_type, lower_id, upper_id))
            lower_id = upper_id
        ranges.append((resource_type, lower_id, None))
    return ranges


async def fetch_proof_shard_range_rows(
    driver: Any,
    config: Any,
    shard_range: tuple[str, str | None, str | None],
    *,
    fetch_rows: int,
    page_sql_builder: Any,
) -> list[dict[str, Any]]:
    """Fetch one exact shard range via compact token expansion or the output view."""
    resource_type, lower_id, upper_id = shard_range
    cursor_id = lower_id
    chunk_rows: list[dict[str, Any]] = []
    compact_reader = config.compact_reader
    if compact_reader is not None:
        while True:
            page_rows, next_cursor_id, raw_count = await compact_reader.fetch_range_page(
                driver,
                resource_type,
                cursor_id,
                upper_id,
                fetch_rows,
                payload_key="payload_json",
            )
            if raw_count == 0:
                break
            chunk_rows.extend(page_rows)
            cursor_id = next_cursor_id
            if raw_count < fetch_rows or (upper_id is not None and cursor_id is not None and cursor_id >= upper_id):
                break
        return chunk_rows
    first_sql = page_sql_builder(
        config.output_relation, config.columns, has_lower=lower_id is not None, has_upper=upper_id is not None
    )
    next_sql = page_sql_builder(config.output_relation, config.columns, has_lower=True, has_upper=upper_id is not None)
    is_first_page = True
    while True:
        query_args: list[Any] = [config.candidate.dataset_id, resource_type]
        if cursor_id is not None:
            query_args.append(cursor_id)
        if upper_id is not None:
            query_args.append(upper_id)
        query_args.append(fetch_rows)
        page_records = await driver.fetch(first_sql if is_first_page else next_sql, *query_args)
        is_first_page = False
        if not page_records:
            break
        chunk_rows.extend(dict(resource_record) for resource_record in page_records)
        cursor_id = page_records[-1]["resource_id"]
        if len(page_records) < fetch_rows or (upper_id is not None and cursor_id >= upper_id):
            break
    return chunk_rows


def has_verified_frozen_body_hashes(binding_by_field: Mapping[str, Any] | None) -> bool:
    """Report whether validate_frozen_output verifies every stored body and token hash for this layout."""
    if not isinstance(binding_by_field, Mapping):
        return False
    if binding_by_field.get("contract") != generic_storage.NAMED_COMPACT_CONTRACT:
        return False
    tables_by_root = binding_by_field.get("tables")
    if not isinstance(tables_by_root, Mapping) or "resource_output_aliases" not in tables_by_root:
        return False
    payload_format = binding_by_field.get("payload_format")
    if payload_format == compact_payload.SHARED_BODY_FORMAT:
        return compact_layout.SHARED_BODY_ROOT in tables_by_root
    if payload_format == compact_payload.COMPACT_V2_FORMAT:
        return compact_layout.SHARED_BODY_ROOT in tables_by_root and "resource_shared_body_index" in tables_by_root
    return False


async def run_frozen_direct_content_proof(
    reader: Any,
    directory: Any,
    policy: Any,
    document: Mapping[str, Any],
    *,
    scope_resources: tuple[str, ...],
    contract: str | None,
    verify_payload_hashes: bool = True,
) -> tuple[Any, tuple[str, str]]:
    """Run direct frozen-candidate content proof, using identity-only scans when payloads are already validated."""
    from process.provider_directory_content_proof import (
        compact_content_proof_scope,
        parallel_content_proof_scope,
    )
    from process.provider_directory_stage2_parallel import has_frozen_reader_pool

    dataset_id = document["identity"]["dataset_id"]
    index_table = document["tables"].get("resource_output_aliases") or document["tables"][generic_storage.RESOURCE]
    index_coordinates = (index_table.get("schema", policy.schema), index_table["name"])
    if verify_payload_hashes:
        coordinates = (policy.schema, document["tables"][generic_storage.RESOURCE]["name"])
        compact_reader = await load_compact_resource_reader(
            reader.connection, policy.schema, document, dataset_id, include_native_verifier=True
        )
    else:
        coordinates = index_coordinates
        compact_reader = None
    proof_scope = (
        parallel_content_proof_scope(
            None,
            index_coordinates,
            coordinates,
            compact_reader=compact_reader,
        )
        if has_frozen_reader_pool()
        else compact_content_proof_scope(compact_reader)
    )
    with proof_scope:
        direct = await directory._endpoint_dataset_content_proof(
            reader,
            dataset_id,
            scope_resources,
            verify_payload_hashes=verify_payload_hashes,
            resource_hash_contract=contract,
            resource_relation=coordinates,
        )
    return direct, coordinates
