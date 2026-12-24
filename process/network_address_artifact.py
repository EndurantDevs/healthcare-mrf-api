# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Named address editions with logical publication and data provenance."""

import hashlib
import json
import re
from dataclasses import asdict
from uuid import UUID

from process import entity_address_result_generation as generation
from process.entity_address_retained_names import has_matching_live_address_generation, retained_address_name
from process.network_address_projection import PinnedAddressSource, _identifier
from process.network_cms_registry_address_capture import NativeReceiptSession, _NativeMappings
from process.network_compact_layout import CompactAddressRelation

CONTRACT = "network_address_artifact.postgres.v1"
_MAX_DESCRIPTOR_BYTES = 256 * 1024
_TABLE = "entity_address_unified"
_AUTHORITY = "entity_address_result_generation"
_LEGACY_FIELDS = {
    "contract",
    "database",
    "namespace",
    "protected_owner_oid",
    "table",
    "authority_table_oid",
    "authority",
    "generation_id",
    "alias_generation",
    "alias_catalog_sha256",
    "catalog",
    "runtime_roles",
    "descriptor_sha256",
}
_FIELDS = {
    "contract",
    "revision",
    "namespace",
    "table",
    "retained_table",
    "authority",
    "generation_id",
    "alias_generation",
    "descriptor_sha256",
}


class NetworkAddressArtifactError(ValueError):
    """The declared named address edition or its logical source scope differs."""


def _require(condition, reason):
    if not condition:
        raise NetworkAddressArtifactError("network_address_artifact_" + reason)


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)


def _digest(value):
    return hashlib.sha256(_json(value).encode()).hexdigest()


def _sha(value):
    _require(type(value) is str and re.fullmatch(r"[0-9a-f]{64}", value) is not None, "descriptor_invalid")
    return value


class _CatalogMappings(_NativeMappings):
    def all(self):
        """Complete the existing receipt adapter's bounded result interface."""
        return self

    def one(self):
        """Require one result row for the existing SQLAlchemy data interface."""
        _require(len(self) == 1, "catalog_row_invalid")
        return self[0]


class _CatalogRows(_CatalogMappings):
    def mappings(self):
        """Preserve SQLAlchemy's explicit mapping view for existing receipt checks."""
        return _CatalogMappings(self)

    def all(self):
        """Unmapped receipt comparisons use ordered tuples, as SQLAlchemy does."""
        return [tuple(row.values()) for row in self]

    def one(self):
        """Expose one ordered native row for existing positional catalog readers."""
        return tuple(super().one().values())

    def scalars(self):
        """Keep the existing receipt reader's scalar-list comparisons intact."""
        return _CatalogMappings(next(iter(row.values())) for row in self)


class _CatalogSession(NativeReceiptSession):
    async def execute(self, statement, parameters=None):
        """Reuse native receipt binds/JSON decoding on the caller's transaction."""
        return _CatalogRows(await super().execute(statement, parameters))


def _roles(runtime_roles):
    _require(type(runtime_roles) is tuple and 0 < len(runtime_roles) <= 128, "roles_invalid")
    _require(tuple(sorted(set(runtime_roles))) == runtime_roles, "roles_invalid")
    for role in runtime_roles:
        _identifier(role)
    return runtime_roles


def _authority_document(value):
    fields = {"local_lineage_id", "local_generation", "origin_lineage_id", "origin_generation", "published_at"}
    _require(type(value) is dict and set(value) in (fields, fields | {"relation_oids"}), "descriptor_invalid")
    serving = generation.validate_entity_address_serving_generation(
        {field: value[field] for field in ("origin_lineage_id", "origin_generation", "published_at")}
    )
    lineage = value["local_lineage_id"]
    _require(type(lineage) is str and str(UUID(lineage)) == lineage and UUID(lineage).int, "generation_invalid")
    _require(type(value["local_generation"]) is int and 0 < value["local_generation"] < 2**63, "generation_invalid")
    return {"local_lineage_id": lineage, "local_generation": value["local_generation"], **serving.as_dict()}


def _retained_name(table_oid):
    """Native rotation renames a replaced address heap by this convention."""
    return _TABLE + "_retained_" + format(table_oid, "x")


def _converted_legacy(binding_by_field):
    """Decode a pre-named descriptor into revision 1, keeping its saved authority verbatim for the key."""
    schema = binding_by_field["namespace"]["name"]
    key = binding_by_field["table"]["oid"]
    _require(type(key) is int, "descriptor_invalid")
    return {
        "contract": CONTRACT,
        "revision": 1,
        "namespace": {"name": schema},
        "table": asdict(CompactAddressRelation(schema, _TABLE)),
        "retained_table": asdict(CompactAddressRelation(schema, _retained_name(key))),
        "authority": _authority_document(binding_by_field["authority"]),
        "legacy_authority": binding_by_field["authority"],
        **{field: binding_by_field[field] for field in ("generation_id", "alias_generation", "descriptor_sha256")},
    }


def _require_keyed_generation(binding_by_field):
    """One rule for every shape: the generation key is the digest of the authority document it was made from."""
    authority = _authority_document(binding_by_field["authority"])
    # Historical keys digest the saved authority verbatim; its relation tokens are opaque and never resolved.
    keyed_authority = binding_by_field.get("legacy_authority", binding_by_field["authority"])
    _require(_authority_document(keyed_authority) == authority, "generation_invalid")
    _require(binding_by_field["generation_id"] == _digest(keyed_authority), "generation_invalid")


def _descriptor(binding_by_field):
    """Validate a named or historical address descriptor and return its canonical decoded form."""
    from process import network_bootstrap_address_artifact as bootstrap
    from process import network_indexed_address_artifact as indexed

    if type(binding_by_field) is dict and binding_by_field.get("contract") == bootstrap.CONTRACT:
        return bootstrap._descriptor(binding_by_field)
    if type(binding_by_field) is dict and binding_by_field.get("contract") == indexed.CONTRACT:
        return indexed._descriptor(binding_by_field)
    _require(type(binding_by_field) is dict, "descriptor_invalid")
    if set(binding_by_field) == _LEGACY_FIELDS:
        binding_by_field = _converted_legacy(binding_by_field)
    _require(
        set(binding_by_field) in (_FIELDS, _FIELDS | {"legacy_authority"}) and binding_by_field["contract"] == CONTRACT,
        "descriptor_invalid",
    )
    _require(type(binding_by_field["revision"]) is int and binding_by_field["revision"] in (1, 2), "descriptor_invalid")
    _require(
        type(binding_by_field["namespace"]) is dict and set(binding_by_field["namespace"]) == {"name"},
        "descriptor_invalid",
    )
    relation = CompactAddressRelation(**binding_by_field["table"])
    _require(
        relation.schema_name == binding_by_field["namespace"]["name"] and relation.table_name == _TABLE,
        "descriptor_invalid",
    )
    _require_keyed_generation(binding_by_field)
    _sha(binding_by_field["generation_id"])
    _sha(binding_by_field["descriptor_sha256"])
    _require(
        type(binding_by_field["alias_generation"]) is int and binding_by_field["alias_generation"] >= 0,
        "descriptor_invalid",
    )
    retained = CompactAddressRelation(**binding_by_field["retained_table"])
    _require(
        retained.schema_name == relation.schema_name and retained.table_name.startswith(_TABLE + "_retained_"),
        "descriptor_invalid",
    )
    if binding_by_field["revision"] == 2:
        _require(
            _digest({key: field_value for key, field_value in binding_by_field.items() if key != "descriptor_sha256"})
            == binding_by_field["descriptor_sha256"],
            "descriptor_digest_invalid",
        )
    _require(len(_json(binding_by_field).encode()) <= _MAX_DESCRIPTOR_BYTES, "descriptor_invalid")
    return json.loads(_json(binding_by_field))


def address_artifact_data(binding):
    """Compare named Source data across the supported historical descriptor encodings."""
    descriptor = _descriptor(binding)
    document_by_field = {
        key: value
        for key, value in descriptor.items()
        if key not in {"revision", "descriptor_sha256", "retained_table"}
    }
    if "origin_artifact" in document_by_field:
        document_by_field["origin_artifact"] = address_artifact_data(document_by_field["origin_artifact"])
    return document_by_field


async def _require_api_read_context(connection, api_read):
    _require(type(api_read) is bool, "read_mode_invalid")
    if api_read:
        _require(connection.is_in_transaction(), "transaction_required")
        modes = await connection.fetchrow(
            "SELECT current_setting('transaction_isolation'),current_setting('transaction_read_only')"
        )
        _require(tuple(modes) in (("repeatable read", "on"), ("serializable", "on")), "read_snapshot_required")


async def _require_capture_snapshot(connection):
    _require(connection.is_in_transaction(), "transaction_required")
    _require(
        await connection.fetchval("SHOW transaction_isolation") in {"repeatable read", "serializable"},
        "snapshot_required",
    )


async def _current_authority(connection, schema):
    logical, legacy_by_field = await _current_authority_documents(connection, schema)
    return logical, _digest(legacy_by_field)


async def _current_authority_documents(connection, schema):
    record = await connection.fetchrow(
        "SELECT local_lineage_id,local_generation,origin_lineage_id,origin_generation,published_at,relation_oids "
        f"FROM {_identifier(schema)}.{_AUTHORITY} WHERE singleton IS TRUE"
    )
    _require(record is not None, "generation_unpublished")
    authority_by_field = dict(record)
    for name in ("local_lineage_id", "origin_lineage_id"):
        authority_by_field[name] = str(authority_by_field[name])
    timestamp = authority_by_field["published_at"]
    if hasattr(timestamp, "isoformat"):
        authority_by_field["published_at"] = timestamp.isoformat(timespec="microseconds").replace("+00:00", "Z")
    logical = _authority_document(authority_by_field)
    legacy_by_field = {
        **logical,
        "published_at": authority_by_field["published_at"],
        "relation_oids": authority_by_field["relation_oids"],
    }
    return logical, legacy_by_field


def _logical_retained_name(table_name, authority):
    return retained_address_name(
        table_name, {field: authority[field] for field in ("origin_lineage_id", "origin_generation", "published_at")}
    )


async def capture_network_address_artifact(connection, address_source, *, runtime_roles=()):
    """Read the configured current edition while its logical transaction remains pinned."""
    from process import network_bootstrap_address_artifact as bootstrap

    _require(type(address_source) is PinnedAddressSource and address_source.table_name == _TABLE, "source_invalid")
    if bootstrap.is_bootstrap_source(address_source):
        return await bootstrap.capture_bootstrap_address_artifact(
            connection, address_source, runtime_roles=runtime_roles
        )
    await _require_capture_snapshot(connection)
    for table in (_TABLE, _AUTHORITY):
        await connection.execute(
            f"LOCK TABLE ONLY {_identifier(address_source.schema_name)}.{_identifier(table)} IN ACCESS SHARE MODE NOWAIT"
        )
    authority, legacy_by_field = await _current_authority_documents(connection, address_source.schema_name)
    _require(
        await has_matching_live_address_generation(
            connection,
            address_source.schema_name,
            address_source.table_name,
            {field: authority[field] for field in ("origin_lineage_id", "origin_generation", "published_at")},
        ),
        "source_generation_changed",
    )
    _require(
        address_source.generation_id in {_digest(authority), _digest(legacy_by_field)}, "source_generation_changed"
    )
    # A pin made with the historical key keeps the saved document that key digests.
    legacy_authority = None if address_source.generation_id == _digest(authority) else legacy_by_field
    return await _edition_descriptor(connection, address_source.schema_name, authority, legacy_authority)


async def _edition_descriptor(connection, schema_name, authority, legacy_authority=None):
    """Describe one published edition by its authority document and the current alias generation."""
    from process import entity_address_snapshot_alias as alias

    _, _, alias_generation = await alias._alias_state(_CatalogSession(connection), schema_name)
    document_by_field = {
        "contract": CONTRACT,
        "revision": 2,
        "namespace": {"name": schema_name},
        "table": asdict(CompactAddressRelation(schema_name, _TABLE)),
        "retained_table": asdict(CompactAddressRelation(schema_name, _logical_retained_name(_TABLE, authority))),
        "authority": authority,
        "generation_id": _digest(authority if legacy_authority is None else legacy_authority),
        "alias_generation": alias_generation,
    }
    if legacy_authority is not None:
        document_by_field["legacy_authority"] = legacy_authority
    document_by_field["descriptor_sha256"] = _digest(document_by_field)
    return _descriptor(document_by_field)


async def current_address_descriptor(connection, schema_name):
    """Describe the published edition without locking its heap; callers only compare or save it."""
    authority, _legacy_by_field = await _current_authority_documents(connection, schema_name)
    return await _edition_descriptor(connection, schema_name, authority)


async def note_retired_address(connection, schema_name, retained_name):
    """Keep a retired edition's description on its table, before the new authority replaces it.

    A publication request stores only the digest of the edition it chose. This note lets a build
    that starts after the cutover find that edition again, and tells cleanup which build needs it.
    """
    descriptor = await current_address_descriptor(connection, schema_name)
    _require(descriptor["retained_table"]["table_name"] == retained_name, "retained_table_unavailable")
    await connection.execute(
        await connection.fetchval(
            "SELECT format('COMMENT ON TABLE %I.%I IS %L',$1::text,$2::text,$3::text)",
            schema_name,
            retained_name,
            _json(descriptor),
        )
    )


async def noted_address_editions(connection, schema_name):
    """Return the saved description of every retired edition that still exists, by table name."""
    notes = await connection.fetch(
        "SELECT c.relname,obj_description(c.oid,'pg_class') AS note FROM pg_catalog.pg_class c "
        "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
        "WHERE n.nspname=$1 AND c.relkind='r' AND starts_with(c.relname::text,$2)",
        schema_name,
        _TABLE + "_retained_",
    )
    descriptor_by_table = {}
    for entry in notes:
        try:
            descriptor = _descriptor(json.loads(entry["note"] or "null"))
        except ValueError:
            continue
        if descriptor["contract"] == CONTRACT and descriptor["retained_table"] == asdict(
            CompactAddressRelation(schema_name, entry["relname"])
        ):
            descriptor_by_table[entry["relname"]] = descriptor
    return descriptor_by_table


async def retired_address_descriptor(connection, schema_name, artifact_sha256):
    """Find the retired edition a request chose, or None while it is live, unnoted or already dropped."""
    for descriptor in (await noted_address_editions(connection, schema_name)).values():
        if descriptor["descriptor_sha256"] == artifact_sha256:
            return descriptor
    return None


async def wait_for_address_cutover(connection, schema_name):
    """Wait out a cutover in progress and prevent the next one until this transaction ends.

    As a transaction's first statement it precedes the snapshot, so later reads see that cutover's result.
    """
    from process.network_phase_transactions import retry_lock_timeouts

    async def lock():
        """Take both table locks, or neither."""
        # Neither the savepoint nor LOCK TABLE takes the snapshot, so a refused lock can be retried.
        async with connection.transaction():
            for table in (_AUTHORITY, _TABLE):
                await connection.execute(
                    f"LOCK TABLE ONLY {_identifier(schema_name)}.{_identifier(table)} IN ACCESS SHARE MODE"
                )

    await retry_lock_timeouts(lock)


async def resolve_network_address_artifact(connection, address_source):
    """Capture the source's edition while it is live, or read the note left when a cutover retired it."""
    for descriptor in (await noted_address_editions(connection, address_source.schema_name)).values():
        if descriptor["generation_id"] == address_source.generation_id:
            await verify_network_address_artifact(connection, descriptor)
            return descriptor
    return await capture_network_address_artifact(connection, address_source)


async def verify_network_address_artifact(connection, descriptor, *, runtime_roles=(), api_read=False):
    """Resolve named metadata and its supported historical rename alias."""
    from process import network_bootstrap_address_artifact as bootstrap
    from process import network_indexed_address_artifact as indexed

    await _require_api_read_context(connection, api_read)
    await _require_capture_snapshot(connection)
    descriptor = _descriptor(descriptor)
    if descriptor["contract"] == bootstrap.CONTRACT:
        return await bootstrap.verify_bootstrap_address_artifact(connection, descriptor, runtime_roles=runtime_roles)
    if descriptor["contract"] == indexed.CONTRACT:
        return await indexed.verify_indexed_address_artifact(
            connection, descriptor, runtime_roles=runtime_roles, api_read=api_read
        )
    relation = await pinned_address_heap(connection, descriptor)
    await connection.execute(
        f"LOCK TABLE ONLY {_identifier(relation.schema_name)}.{_identifier(relation.table_name)} IN ACCESS SHARE MODE NOWAIT"
    )
    resolved = await pinned_address_heap(connection, descriptor)
    if resolved != relation:
        await connection.execute(
            f"LOCK TABLE ONLY {_identifier(resolved.schema_name)}.{_identifier(resolved.table_name)} IN ACCESS SHARE MODE NOWAIT"
        )
        _require(await pinned_address_heap(connection, descriptor) == resolved, "table_changed")
    qualified = _identifier(resolved.schema_name) + "." + _identifier(resolved.table_name)
    await connection.fetch(f"SELECT * FROM {qualified} LIMIT 0")
    return resolved


async def pinned_address_heap(connection, descriptor, *, presence=None):
    """Name the live table only while it holds the pinned generation, otherwise the heap rotation retained."""
    descriptor = _descriptor(descriptor)
    live = CompactAddressRelation(**descriptor["table"])
    retained = CompactAddressRelation(**descriptor["retained_table"])
    if presence is None:
        presence = await connection.fetchrow(
            "SELECT to_regclass($1) IS NOT NULL AS authority,to_regclass($2) IS NOT NULL AS live,"
            "to_regclass($3) IS NOT NULL AS retained",
            _identifier(live.schema_name) + "." + _AUTHORITY,
            _identifier(live.schema_name) + "." + _identifier(live.table_name),
            _identifier(retained.schema_name) + "." + _identifier(retained.table_name),
        )
    # Live fallback is tied only to the portable origin at its actual locked name.
    is_current = (
        (
            await has_matching_live_address_generation(
                connection,
                live.schema_name,
                live.table_name,
                {
                    field: descriptor["authority"][field]
                    for field in ("origin_lineage_id", "origin_generation", "published_at")
                },
            )
        )
        if presence["authority"] is True
        else descriptor["revision"] == 1
    )
    relation_states = [(live, presence["live"] is True and is_current), (retained, presence["retained"] is True)]
    logical_retained = CompactAddressRelation(
        live.schema_name, _logical_retained_name(live.table_name, descriptor["authority"])
    )
    if logical_retained != retained:
        relation_states.append(
            (
                logical_retained,
                await connection.fetchval(
                    "SELECT to_regclass($1) IS NOT NULL",
                    _identifier(logical_retained.schema_name) + "." + _identifier(logical_retained.table_name),
                )
                is True,
            )
        )
    candidates = [relation for relation, is_readable in relation_states if is_readable]
    _require(len(candidates) == 1, "retained_table_unavailable")
    return candidates[0]


def pinned_heap_names(descriptor):
    """Every name one pinned plain edition can carry: live before rotation, retained after it."""
    if type(descriptor) is not dict or descriptor.get("contract") != CONTRACT:
        return frozenset()
    descriptor = _descriptor(descriptor)
    live = CompactAddressRelation(**descriptor["table"])
    return frozenset(
        {
            live,
            CompactAddressRelation(**descriptor["retained_table"]),
            CompactAddressRelation(live.schema_name, _logical_retained_name(live.table_name, descriptor["authority"])),
        }
    )
