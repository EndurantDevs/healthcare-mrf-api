# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Explicitly scoped organization metadata from one retained serving approval."""

import asyncio
import copy
import json
import os
import time
from collections import OrderedDict
from contextlib import asynccontextmanager
from dataclasses import dataclass
from weakref import WeakKeyDictionary

import asyncpg

from db.registry_schema import registry_schema
from process.network_address_projection import _identifier
from process.registry_catalog_policy import RegistryOrganizationVisibility
from process.registry_effective_network_catalog import apply_effective_catalog_sql, effective_catalog_organizations_sql
from process.registry_network_catalog_read import (
    MAX_RESPONSE_BYTES,
    RegistryNetworkCatalogError,
    _catalog_manifest,
    _closed_json,
    _integer,
    _text,
    _uuid,
)

_FIELDS = {
    "group": ("group_id", "group_kind", "display_name", "aliases", "archived", "revision"),
    "company": (
        "company_id",
        "display_name",
        "display_name_origin",
        "roles",
        "aliases",
        "archived",
        "revision",
        "role_assertions",
        "identifier_assertions",
        "group_assertions",
    ),
}


_READ_SQL = """WITH scoped AS MATERIALIZED (
              SELECT record_key,record_json FROM {namespace}.registry_approved_record
              WHERE approved_revision=$1 AND record_kind=$2 AND record_key=ANY($3::text[])
                AND record_json->'archived'='false'::jsonb
                AND $4::text[] IS NOT NULL
            ), page AS MATERIALIZED (
              SELECT * FROM scoped ORDER BY record_key OFFSET $5 LIMIT $6
            ), bounds AS (
              SELECT coalesce(sum(octet_length(record_json::text)),0)+$6::bigint*1024<=$7 AS bounded FROM page
            ) SELECT (SELECT count(*) FROM scoped)::bigint AS total,bounds.bounded,
              CASE WHEN bounds.bounded THEN coalesce((SELECT jsonb_agg(document ORDER BY record_key)
                FROM (SELECT record_key,{projection} AS document FROM page) documents),'[]'::jsonb)::text END AS rows_json
              FROM bounds"""


def _ids(values):
    if type(values) not in (tuple, list) or len(values) > 5000:
        raise ValueError("registry_serving_organization_scope_invalid")
    identities = tuple(values)
    for identity in identities:
        _uuid(identity)
    if len(set(identities)) != len(identities):
        raise ValueError("registry_serving_organization_scope_invalid")
    return identities


def _projection(record_kind, namespace, *, exclusions=False):
    fields = []
    for name in _FIELDS[record_kind]:
        value = f"page.record_json->'{name}'"
        if name in ("aliases", "role_assertions", "identifier_assertions"):
            value = f"coalesce({value},'[]'::jsonb)"
        elif name == "display_name_origin":
            value = f"coalesce({value},'\"unknown\"'::jsonb)"
        elif name == "group_assertions":
            value = f"""coalesce((SELECT jsonb_agg(assertion ORDER BY ordinal)
              FROM jsonb_array_elements(coalesce(page.record_json->'group_assertions','[]'::jsonb))
                WITH ORDINALITY item(assertion,ordinal)
              LEFT JOIN {namespace}.registry_approved_record target ON target.approved_revision=$1
                AND target.record_kind='group' AND target.record_key=assertion->>'group_id'
                AND target.record_json->'archived'='false'::jsonb
                AND target.record_json->>'group_kind'=assertion->>'group_kind'
              WHERE assertion->>'company_id'=page.record_key AND (
                (assertion->>'relationship_kind'='verified_no_affiliation' AND assertion->>'group_id' IS NULL)
                OR (target.record_key IS NOT NULL AND assertion->>'group_id'=ANY($4::text[])))),'[]'::jsonb)"""
        fields.extend((f"'{name}'", value))
    projection = "jsonb_build_object(" + ",".join(fields) + ")"
    return (
        projection.replace("assertion->>'group_id'=ANY($4::text[])", "NOT (assertion->>'group_id')=ANY($4::text[])")
        if exclusions
        else projection
    )


def _items(document, record_kind, record_ids, excluded_ids=()):
    organization_rows = _closed_json(document.encode(), MAX_RESPONSE_BYTES)
    if type(organization_rows) is not list:
        raise ValueError("registry_serving_organization_document_invalid")
    identities = set()
    for organization_by_field in organization_rows:
        if type(organization_by_field) is not dict or set(organization_by_field) != set(_FIELDS[record_kind]):
            raise ValueError("registry_serving_organization_document_invalid")
        identity = organization_by_field[record_kind + "_id"]
        _uuid(identity)
        if (
            (record_ids is not None and identity not in record_ids)
            or identity in excluded_ids
            or identity in identities
            or organization_by_field["archived"] is not False
        ):
            raise ValueError("registry_serving_organization_document_invalid")
        identities.add(identity)
        _text(organization_by_field["display_name"], 512)
        _integer(organization_by_field["revision"], 9223372036854775807)
        if type(organization_by_field["aliases"]) is not list or len(organization_by_field["aliases"]) > 100:
            raise ValueError("registry_serving_organization_document_invalid")
        for alias in organization_by_field["aliases"]:
            _text(alias, 512)
        if record_kind == "group":
            if organization_by_field["group_kind"] not in ("corporate_parent", "naic_group"):
                raise ValueError("registry_serving_organization_document_invalid")
        elif any(
            type(organization_by_field[name]) is not list
            for name in ("roles", "role_assertions", "identifier_assertions", "group_assertions")
        ):
            raise ValueError("registry_serving_organization_document_invalid")
    return organization_rows


@dataclass(frozen=True)
class RegistryOrganizationCatalogQuery:
    record_kind: str
    record_ids: tuple[str, ...] | None = None
    allowed_group_ids: tuple[str, ...] = ()
    generation_id: int | None = None
    limit: int = 50
    offset: int = 0

    def __post_init__(self):
        if type(self.record_kind) is not str or self.record_kind not in _FIELDS:
            raise ValueError("registry_serving_organization_kind_invalid")
        if self.record_ids is not None:
            object.__setattr__(self, "record_ids", _ids(self.record_ids))
        object.__setattr__(self, "allowed_group_ids", _ids(self.allowed_group_ids))
        _integer(self.limit, 100)
        _integer(self.offset, 1000000, minimum=0)
        if self.generation_id is not None:
            _integer(self.generation_id, 9223372036854775807)


def _read_scope(query, organization_policy):
    if type(query) is not RegistryOrganizationCatalogQuery:
        raise ValueError("registry_serving_organization_scope_invalid")
    if organization_policy is None:
        return _ids(query.record_ids), _ids(query.allowed_group_ids), ()
    if type(organization_policy) is not RegistryOrganizationVisibility or query.allowed_group_ids:
        raise ValueError("registry_serving_organization_scope_invalid")
    return query.record_ids, organization_policy.excluded_group_ids, organization_policy.exclusions(query.record_kind)


_ORGANIZATION_READ_CACHE: OrderedDict[tuple, tuple[float, dict]] = OrderedDict()
_ORGANIZATION_READ_CACHE_MAX_KEYS = 256
_ORGANIZATION_SNAPSHOT_CACHE: OrderedDict[tuple, tuple[float, dict]] = OrderedDict()
_ORGANIZATION_SNAPSHOT_CACHE_MAX_KEYS = 8
_ORGANIZATION_SNAPSHOT_MAX_ROWS = 20_000
_ORGANIZATION_SNAPSHOT_MAX_BYTES = 32 * 1024 * 1024
_DEFAULT_ORGANIZATION_CACHE_TTL_SECONDS = 21600.0


@dataclass
class _SingleflightSlot:
    lock: asyncio.Lock
    waiters: int = 0


_SNAPSHOT_LOCKS_BY_LOOP: WeakKeyDictionary[asyncio.AbstractEventLoop, dict[tuple, _SingleflightSlot]] = (
    WeakKeyDictionary()
)

_SNAPSHOT_SQL = """WITH pinned_organizations AS MATERIALIZED (
              SELECT approved_revision,record_kind,record_key,record_json FROM {effective_records_sql} records
            ), active AS MATERIALIZED (
              SELECT record_kind,record_key,record_json,octet_length(record_json::text) AS doc_bytes
              FROM pinned_organizations
              WHERE approved_revision=$1 AND record_kind IN ('company','group')
                AND record_json->'archived'='false'::jsonb
            ), bounds AS (
              SELECT count(*)<=$2 AND coalesce(sum(doc_bytes),0)<=$3 AS bounded FROM active
            ) SELECT bounds.bounded,
              CASE WHEN bounds.bounded THEN coalesce((SELECT jsonb_agg(
                jsonb_build_object('record_kind',record_kind,'record_key',record_key,'record_json',record_json,'doc_bytes',doc_bytes)
                ORDER BY record_kind,record_key) FROM active),'[]'::jsonb)::text END AS rows_json
              FROM bounds"""


def _organization_cache_ttl() -> float:
    raw = os.getenv("HLTHPRT_REGISTRY_ORGANIZATION_CACHE_TTL_SECONDS")
    if raw is None:
        return _DEFAULT_ORGANIZATION_CACHE_TTL_SECONDS
    try:
        return max(0.0, float(raw))
    except ValueError:
        return _DEFAULT_ORGANIZATION_CACHE_TTL_SECONDS


@asynccontextmanager
async def _snapshot_singleflight(snapshot_key: tuple):
    loop = asyncio.get_running_loop()
    slot_by_key = _SNAPSHOT_LOCKS_BY_LOOP.setdefault(loop, {})
    slot = slot_by_key.get(snapshot_key)
    if slot is None:
        slot = _SingleflightSlot(lock=asyncio.Lock())
        slot_by_key[snapshot_key] = slot
    slot.waiters += 1
    try:
        async with slot.lock:
            yield
    finally:
        slot.waiters -= 1
        if slot.waiters == 0 and slot_by_key.get(snapshot_key) is slot:
            slot_by_key.pop(snapshot_key, None)


def _organization_cache_get(cache_key: tuple):
    entry = _ORGANIZATION_READ_CACHE.get(cache_key)
    if entry is None:
        return None
    expires_at, payload = entry
    if time.monotonic() >= expires_at:
        _ORGANIZATION_READ_CACHE.pop(cache_key, None)
        return None
    _ORGANIZATION_READ_CACHE.move_to_end(cache_key)
    return copy.deepcopy(payload)


def _organization_cache_set(cache_key: tuple, payload: dict) -> dict:
    ttl_seconds = _organization_cache_ttl()
    if ttl_seconds <= 0:
        return payload
    _ORGANIZATION_READ_CACHE[cache_key] = (time.monotonic() + ttl_seconds, copy.deepcopy(payload))
    _ORGANIZATION_READ_CACHE.move_to_end(cache_key)
    while len(_ORGANIZATION_READ_CACHE) > _ORGANIZATION_READ_CACHE_MAX_KEYS:
        _ORGANIZATION_READ_CACHE.popitem(last=False)
    return copy.deepcopy(payload)


def _snapshot_cache_key(control_schema, manifest):
    generations = getattr(manifest, "source_generations", None)
    metadata_generation = generations.get("fhir_catalog") if isinstance(generations, dict) else None
    if metadata_generation is None:
        return None
    manifest_sha256 = str(getattr(manifest, "manifest_sha256", "") or "")
    return (control_schema, str(manifest.approved_custom_revision), str(metadata_generation), manifest_sha256)


_UNBOUNDED_SNAPSHOT = object()


def _snapshot_cache_get(snapshot_key: tuple):
    entry = _ORGANIZATION_SNAPSHOT_CACHE.get(snapshot_key)
    if entry is None:
        return None
    expires_at, snapshot_by_kind = entry
    if time.monotonic() >= expires_at:
        _ORGANIZATION_SNAPSHOT_CACHE.pop(snapshot_key, None)
        return None
    _ORGANIZATION_SNAPSHOT_CACHE.move_to_end(snapshot_key)
    return snapshot_by_kind


def _snapshot_cache_set(snapshot_key: tuple, snapshot_by_kind: dict):
    ttl_seconds = _organization_cache_ttl()
    if ttl_seconds <= 0:
        return snapshot_by_kind
    _ORGANIZATION_SNAPSHOT_CACHE[snapshot_key] = (time.monotonic() + ttl_seconds, snapshot_by_kind)
    _ORGANIZATION_SNAPSHOT_CACHE.move_to_end(snapshot_key)
    while len(_ORGANIZATION_SNAPSHOT_CACHE) > _ORGANIZATION_SNAPSHOT_CACHE_MAX_KEYS:
        _ORGANIZATION_SNAPSHOT_CACHE.popitem(last=False)
    return snapshot_by_kind


def _filter_group_assertions(
    assertions, record_key: str, group_kinds_by_id: dict, group_id_set: set, *, has_exclusions: bool
) -> list:
    filtered_assertions = []
    for assertion in assertions or ():
        if type(assertion) is not dict or assertion.get("company_id") != record_key:
            continue
        target_group_id = assertion.get("group_id")
        is_no_affiliation = assertion.get("relationship_kind") == "verified_no_affiliation" and target_group_id is None
        is_allowed_group = (
            target_group_id is not None
            and group_kinds_by_id.get(target_group_id) == assertion.get("group_kind")
            and (target_group_id not in group_id_set if has_exclusions else target_group_id in group_id_set)
        )
        if is_no_affiliation or is_allowed_group:
            filtered_assertions.append(assertion)
    return filtered_assertions


def _project_snapshot_document(
    record_kind: str,
    record_key: str,
    raw_document_by_field: dict,
    group_kinds_by_id: dict,
    group_id_set: set,
    *,
    has_exclusions: bool,
) -> dict:
    projected_by_field: dict = {}
    for name in _FIELDS[record_kind]:
        field_value = raw_document_by_field.get(name)
        if name in ("aliases", "role_assertions", "identifier_assertions"):
            projected_by_field[name] = [] if field_value is None else field_value
        elif name == "display_name_origin":
            projected_by_field[name] = "unknown" if field_value is None else field_value
        elif name == "group_assertions":
            projected_by_field[name] = _filter_group_assertions(
                field_value, record_key, group_kinds_by_id, group_id_set, has_exclusions=has_exclusions
            )
        else:
            projected_by_field[name] = field_value
    return projected_by_field


def _page_from_snapshot(
    snapshot_by_kind: dict, manifest, query, organization_policy, record_ids, excluded_ids, group_ids
) -> dict:
    has_exclusions = organization_policy is not None
    record_id_set = set(record_ids) if record_ids is not None else None
    excluded_id_set = set(excluded_ids)
    matched_rows = [
        entry
        for entry in snapshot_by_kind[query.record_kind]
        if (record_id_set is None or entry["record_key"] in record_id_set)
        and (not has_exclusions or entry["record_key"] not in excluded_id_set)
    ]
    total = len(matched_rows)
    page_rows = matched_rows[query.offset : query.offset + query.limit]
    if sum(entry["doc_bytes"] for entry in page_rows) + query.limit * 1024 > MAX_RESPONSE_BYTES:
        raise ValueError("registry_serving_organization_response_bounds")
    group_kinds_by_id = snapshot_by_kind["group_kinds_by_id"]
    group_id_set = set(group_ids)
    projected_documents = [
        _project_snapshot_document(
            query.record_kind,
            entry["record_key"],
            entry["record_json"],
            group_kinds_by_id,
            group_id_set,
            has_exclusions=has_exclusions,
        )
        for entry in page_rows
    ]
    organization_records = _items(
        json.dumps(projected_documents, ensure_ascii=False, separators=(",", ":")),
        query.record_kind,
        record_ids,
        excluded_ids,
    )
    if len(organization_records) != min(query.limit, max(total - query.offset, 0)):
        raise ValueError("registry_serving_organization_document_invalid")
    return {
        "generation": str(manifest.generation_id),
        "approved_custom_revision": str(manifest.approved_custom_revision),
        "record_kind": query.record_kind,
        "total": total,
        "offset": query.offset,
        "limit": query.limit,
        "items": organization_records,
    }


async def _load_organization_snapshot(connection, manifest, effective_records_sql: str):
    snapshot_row = await connection.fetchrow(
        _SNAPSHOT_SQL.format(effective_records_sql=effective_records_sql),
        manifest.approved_custom_revision,
        _ORGANIZATION_SNAPSHOT_MAX_ROWS,
        _ORGANIZATION_SNAPSHOT_MAX_BYTES,
    )
    if snapshot_row is None or snapshot_row["bounded"] is not True or snapshot_row["rows_json"] is None:
        return None
    raw_entries = json.loads(snapshot_row["rows_json"])
    snapshot_by_kind: dict = {"company": [], "group": [], "group_kinds_by_id": {}}
    for entry in raw_entries:
        kind = entry["record_kind"]
        snapshot_by_kind[kind].append(entry)
        if kind == "group":
            snapshot_by_kind["group_kinds_by_id"][entry["record_key"]] = entry["record_json"].get("group_kind")
    return snapshot_by_kind


async def _try_snapshot_organization_page(
    connection,
    control_schema: str,
    manifest,
    query,
    organization_policy,
    record_ids,
    excluded_ids,
    group_ids,
):
    snapshot_key = _snapshot_cache_key(control_schema, manifest)
    ttl_seconds = _organization_cache_ttl()
    is_snapshot_enabled = snapshot_key is not None and ttl_seconds > 0
    cached_snapshot = _snapshot_cache_get(snapshot_key) if is_snapshot_enabled else None
    if cached_snapshot is not None and cached_snapshot is not _UNBOUNDED_SNAPSHOT:
        return _page_from_snapshot(
            cached_snapshot, manifest, query, organization_policy, record_ids, excluded_ids, group_ids
        ), None
    is_company_pushdown_eligible = query.record_kind == "company" and record_ids is not None
    if not is_snapshot_enabled or cached_snapshot is _UNBOUNDED_SNAPSHOT:
        effective_records_sql = await effective_catalog_organizations_sql(
            connection, manifest, control_schema, company_ids=record_ids if is_company_pushdown_eligible else None
        )
        return None, effective_records_sql
    is_unbounded = False
    async with _snapshot_singleflight(snapshot_key):
        cached_snapshot = _snapshot_cache_get(snapshot_key)
        if cached_snapshot is _UNBOUNDED_SNAPSHOT:
            is_unbounded = True
            effective_records_sql = None
        elif cached_snapshot is not None:
            return _page_from_snapshot(
                cached_snapshot, manifest, query, organization_policy, record_ids, excluded_ids, group_ids
            ), None
        else:
            effective_records_sql = await effective_catalog_organizations_sql(
                connection, manifest, control_schema, company_ids=None
            )
            loaded_snapshot = (
                await _load_organization_snapshot(connection, manifest, effective_records_sql)
                if effective_records_sql is not None
                else None
            )
            if loaded_snapshot is not None:
                _snapshot_cache_set(snapshot_key, loaded_snapshot)
                return _page_from_snapshot(
                    loaded_snapshot, manifest, query, organization_policy, record_ids, excluded_ids, group_ids
                ), effective_records_sql
            if effective_records_sql is not None:
                _snapshot_cache_set(snapshot_key, _UNBOUNDED_SNAPSHOT)
    if is_unbounded or (effective_records_sql is not None and is_company_pushdown_eligible):
        effective_records_sql = await effective_catalog_organizations_sql(
            connection, manifest, control_schema, company_ids=record_ids if is_company_pushdown_eligible else None
        )
    return None, effective_records_sql


def _organization_cache_key(control_schema, manifest, query, organization_policy, record_ids, excluded_ids, group_ids):
    generations = getattr(manifest, "source_generations", None)
    metadata_generation = generations.get("fhir_catalog") if isinstance(generations, dict) else None
    if metadata_generation is None:
        return None
    return (
        control_schema,
        str(manifest.generation_id),
        str(manifest.approved_custom_revision),
        str(metadata_generation),
        query.record_kind,
        organization_policy is not None,
        record_ids,
        excluded_ids,
        group_ids,
        query.offset,
        query.limit,
    )


def _organization_read_statement_and_params(
    *,
    control_schema: str,
    manifest,
    query,
    organization_policy,
    record_ids,
    excluded_ids,
    group_ids,
    effective_records_sql: str | None,
):
    namespace = _identifier(control_schema)
    projection = _projection(query.record_kind, namespace, exclusions=organization_policy is not None)
    sql = _READ_SQL
    if organization_policy is not None:
        sql = sql.replace("record_key=ANY($3::text[])", "NOT record_key=ANY($3::text[])")
        if record_ids is not None:
            sql = sql.replace("AND $4::text[] IS NOT NULL", "AND $4::text[] IS NOT NULL AND record_key=ANY($8::text[])")
    parameters = (
        manifest.approved_custom_revision,
        query.record_kind,
        record_ids if organization_policy is None else excluded_ids,
        group_ids,
        query.offset,
        query.limit,
        MAX_RESPONSE_BYTES,
    )
    if organization_policy is not None and record_ids is not None:
        parameters += (record_ids,)
    statement = sql.format(namespace=namespace, projection=projection)
    if effective_records_sql is not None:
        statement = apply_effective_catalog_sql(statement, "pinned_organizations", control_schema)
        statement = (
            "WITH pinned_organizations AS MATERIALIZED ("
            "SELECT approved_revision,record_kind,record_key,record_json "
            f"FROM {effective_records_sql} records), " + statement.removeprefix("WITH ")
        )
    return statement, parameters


async def read_registry_serving_organizations(
    connection, query, *, organization_policy=None, control_schema=None, manifest=None
):
    """Read selected metadata with independent visibility in one retained approval.

    Trusted v2 callers supply default-visible typed exceptions. The prepared
    explicit-record scope remains available to callers that supply no v2 policy.
    Groups never confer company/network access; the caller owns the snapshot.
    """
    record_ids, group_ids, excluded_ids = _read_scope(query, organization_policy)
    control_schema = control_schema if control_schema is not None else registry_schema()
    try:
        manifest = await _catalog_manifest(connection, query.generation_id, control_schema, manifest)
        cache_key = _organization_cache_key(
            control_schema, manifest, query, organization_policy, record_ids, excluded_ids, group_ids
        )
        if cache_key is not None and (cached_page := _organization_cache_get(cache_key)) is not None:
            return cached_page
        snapshot_page, effective_records_sql = await _try_snapshot_organization_page(
            connection, control_schema, manifest, query, organization_policy, record_ids, excluded_ids, group_ids
        )
        if snapshot_page is not None:
            return _organization_cache_set(cache_key, snapshot_page) if cache_key is not None else snapshot_page
        statement, parameters = _organization_read_statement_and_params(
            control_schema=control_schema,
            manifest=manifest,
            query=query,
            organization_policy=organization_policy,
            record_ids=record_ids,
            excluded_ids=excluded_ids,
            group_ids=group_ids,
            effective_records_sql=effective_records_sql,
        )
        page_record = await connection.fetchrow(statement, *parameters)
        if page_record is None or page_record["bounded"] is not True:
            raise ValueError("registry_serving_organization_response_bounds")
        organization_records = _items(page_record["rows_json"], query.record_kind, record_ids, excluded_ids)
        total = _integer(page_record["total"], 9223372036854775807, minimum=0)
        if len(organization_records) != min(query.limit, max(total - query.offset, 0)):
            raise ValueError("registry_serving_organization_document_invalid")
        organization_page_by_field = {
            "generation": str(manifest.generation_id),
            "approved_custom_revision": str(manifest.approved_custom_revision),
            "record_kind": query.record_kind,
            "total": total,
            "offset": query.offset,
            "limit": query.limit,
            "items": organization_records,
        }
        return (
            _organization_cache_set(cache_key, organization_page_by_field)
            if cache_key is not None
            else organization_page_by_field
        )
    except (asyncpg.PostgresError, KeyError, TypeError, ValueError) as error:
        raise RegistryNetworkCatalogError("registry_serving_organization_unavailable") from error
