# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Strict, canonical ``custom-import/v1`` definition parsing.

Definitions are declarative data only.  They cannot carry credentials, SQL,
paths, environment-variable references, transforms, or executable selectors.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import yaml

from process.custom_import._source_text import _SourceTextValidationError, validate_source_label
from process.custom_import.derived_query import DerivedQueryField, parse_derived_fields

CONTRACT_VERSION = "custom-import/v1"
MAX_DEFINITION_BYTES = 1024 * 1024
ROOTED_CHILD_TEXT_STORAGE_PROFILE = "rooted_child_text_v1"
ROOT_BOOLEAN_TRUE_STORAGE_PROFILE = "root_boolean_true_v1"
MAX_DEFINITION_DEPTH = 32
MAX_DEFINITION_NODES = 10_000
MAX_HOT_FIELDS = 20
MAX_CHILD_COLLECTIONS = 8
MAX_SELECTION_PROFILES = 4
MAX_CONTEXT_DIMENSIONS = 2
MAX_SELECTION_TERMS = 3
MAX_ORDER_TERMS = 3
MAX_GROUPED_ORDER_TERMS = 4
MAX_REVISION_NUMBER = 2_147_483_647

_IDENTIFIER = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
_FIELD_TYPES = frozenset({"string", "integer", "decimal", "boolean", "date", "timestamp"})
_FORMATS = frozenset({"csv", "tsv", "json", "ndjson", "xml", "parquet"})
_COMPRESSIONS = frozenset({"none", "gzip"})
_DIRECTIONS = frozenset({"asc", "desc"})
_NULLS = frozenset({"first", "last"})
_REFRESH_MODES = frozenset({"upsert", "snapshot"})


class DefinitionError(ValueError):
    """A definition is malformed, unsafe, or exceeds the v1 surface."""


class _StrictYamlLoader(yaml.SafeLoader):
    """Safe loader which rejects duplicate keys and non-string mapping keys."""


def _construct_mapping(loader: _StrictYamlLoader, node, deep: bool = False):
    mapping_by_key: dict[str, Any] = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if not isinstance(key, str):
            raise DefinitionError("YAML object keys must be strings")
        if key in mapping_by_key:
            raise DefinitionError(f"duplicate object key: {key}")
        mapping_by_key[key] = loader.construct_object(value_node, deep=deep)
    return mapping_by_key


_StrictYamlLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG,
    _construct_mapping,
)


def load_json_definition(serialized: str | bytes) -> Mapping[str, Any]:
    """Parse bounded JSON while rejecting duplicate object keys."""

    text = _bounded_text(serialized, "JSON")
    try:
        value = json.loads(text, object_pairs_hook=_json_object)
        return _validate_wire_value(value)
    except json.JSONDecodeError as exc:
        raise DefinitionError(f"invalid JSON definition: {exc.msg}") from exc
    except RecursionError as exc:
        raise DefinitionError("definition exceeds structural limits") from exc


def load_yaml_definition(serialized: str | bytes) -> Mapping[str, Any]:
    """Parse bounded YAML without aliases, duplicate keys, or non-JSON types."""

    text = _bounded_text(serialized, "YAML")
    try:
        for event in yaml.parse(text, Loader=_StrictYamlLoader):
            if isinstance(event, yaml.events.AliasEvent):
                raise DefinitionError("YAML aliases are not allowed")
        value = yaml.load(text, Loader=_StrictYamlLoader)
        return _validate_wire_value(value)
    except DefinitionError:
        raise
    except yaml.YAMLError as exc:
        raise DefinitionError("invalid YAML definition") from exc
    except RecursionError as exc:
        raise DefinitionError("definition exceeds structural limits") from exc


def canonical_json(value: Mapping[str, Any]) -> str:
    """Return a domain-independent canonical JSON representation."""

    checked = _validate_wire_value(value)
    return json.dumps(
        checked,
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def canonical_sha256(value: Mapping[str, Any], *, domain: str = "definition") -> str:
    """Hash canonical JSON with a v1 domain separator."""

    if domain not in {"definition", "schema", "profile", "payload", "event"}:
        raise ValueError("unsupported custom-import digest domain")
    data = canonical_json(value).encode("utf-8")
    prefix = f"{CONTRACT_VERSION}\x00{domain}\x00".encode("ascii")
    return hashlib.sha256(prefix + data).hexdigest()


def _bounded_text(value: str | bytes, label: str) -> str:
    if isinstance(value, bytes):
        try:
            value = value.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise DefinitionError(f"{label} definition must be UTF-8") from exc
    if not isinstance(value, str):
        raise DefinitionError(f"{label} definition must be text")
    if len(value.encode("utf-8")) > MAX_DEFINITION_BYTES:
        raise DefinitionError("definition exceeds the v1 byte limit")
    return value


def _json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    object_by_key: dict[str, Any] = {}
    for key, value in pairs:
        if key in object_by_key:
            raise DefinitionError(f"duplicate object key: {key}")
        object_by_key[key] = value
    return object_by_key


def _validate_wire_value(
    value: Any, *, depth: int = 0, nodes: list[int] | None = None, copy_containers: bool = True
) -> Any:
    if nodes is None:
        nodes = [0]
    nodes[0] += 1
    if depth > MAX_DEFINITION_DEPTH or nodes[0] > MAX_DEFINITION_NODES:
        raise DefinitionError("definition exceeds structural limits")
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        raise DefinitionError("definitions cannot contain floating-point values")
    if isinstance(value, list):
        if not copy_containers:
            for item in value:
                _validate_wire_value(item, depth=depth + 1, nodes=nodes, copy_containers=False)
            return value
        return [_validate_wire_value(item, depth=depth + 1, nodes=nodes) for item in value]
    if isinstance(value, Mapping):
        if not all(isinstance(key, str) for key in value):
            raise DefinitionError("definition object keys must be strings")
        if not copy_containers:
            for item in value.values():
                _validate_wire_value(item, depth=depth + 1, nodes=nodes, copy_containers=False)
            return value
        return {key: _validate_wire_value(item, depth=depth + 1, nodes=nodes) for key, item in value.items()}
    raise DefinitionError("definitions must contain JSON-compatible values only")


def _mapping(value: Any, path: str, *, keys: set[str]) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise DefinitionError(f"{path} must be an object")
    unknown = set(value) - keys
    if unknown:
        raise DefinitionError(f"{path} has unknown key: {min(unknown)}")
    return value


def _array(value: Any, path: str) -> tuple[Any, ...]:
    if not isinstance(value, list):
        raise DefinitionError(f"{path} must be an array")
    return tuple(value)


def _identifier(value: Any, path: str) -> str:
    if not isinstance(value, str) or not _IDENTIFIER.fullmatch(value):
        raise DefinitionError(f"{path} must be lower_snake_case")
    return value


def _integer(value: Any, path: str, *, minimum: int, maximum: int | None = None) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value < minimum:
        raise DefinitionError(f"{path} must be an integer >= {minimum}")
    if maximum is not None and value > maximum:
        raise DefinitionError(f"{path} must be an integer <= {maximum}")
    return value


def _required(value: Mapping[str, Any], key: str, path: str) -> Any:
    if key not in value:
        raise DefinitionError(f"{path}.{key} is required")
    return value[key]


@dataclass(frozen=True)
class Field:
    """Stable dataset slot and schema-specific scalar projection capability."""

    field_id: str
    field_slot: int
    value_type: str
    nullable: bool
    projection_slot: int | None
    collection: str | None


@dataclass(frozen=True)
class KeyPart:
    """Ordered mapping from a child field to a root-key field."""

    child_field: str
    root_field: str


@dataclass(frozen=True)
class ChildCollection:
    """One v1 child collection with a complete parent and child identity."""

    name: str
    parent_key: tuple[KeyPart, ...]
    child_key: tuple[str, ...]


@dataclass(frozen=True)
class ChildMembership:
    """One required sibling-child relationship within the same root family."""

    outer_collection: str
    inner_collection: str
    key_mapping: tuple[tuple[str, str], ...]


@dataclass(frozen=True)
class SourceStream:
    """Declarative input format shape, without a connector or secrets."""

    stream_id: str
    record_kind: str
    child_collection: str | None
    format: str
    compression: str
    record_path: str | None
    snapshot_token: str
    duplicate_policy: str = "reject"


@dataclass(frozen=True)
class FieldAlias:
    """Exact source label mapped within one stream's record scope."""

    stream_id: str
    source_label: str
    field_id: str


@dataclass(frozen=True)
class QueryAlias:
    """Stable public query name mapped to one canonical field identifier."""

    name: str
    field_id: str


@dataclass(frozen=True)
class SortTerm:
    """Bounded selection or result order term."""

    field_id: str
    direction: str
    nulls: str


@dataclass(frozen=True)
class EntitySelection:
    """Closed root-only grouping over one required integer selection field."""

    field_id: str
    group_field_id: str
    group_values: tuple[str, ...]
    by_value_profile: str
    default_profile: str

    def document(self) -> dict[str, object]:
        """Return the exact optional definition and authenticated request object."""

        return {
            "contract": "custom-import/grouped-entity-selection/v1",
            "field": self.field_id,
            "default": "max_per_entity",
            "family_dimension": {"field": self.group_field_id, "values": list(self.group_values)},
            "by_value_profile": self.by_value_profile,
            "default_profile": self.default_profile,
        }


@dataclass(frozen=True)
class QueryContract:
    """Permitted fields and ordering for one root plus optional child context."""

    root_fields: tuple[str, ...]
    child_collection: str | None
    child_fields: tuple[str, ...]
    order_terms: tuple[SortTerm, ...]
    aliases: tuple[QueryAlias, ...] = ()
    sortable_fields: tuple[str, ...] = ()
    entity_selection: EntitySelection | None = None
    derived_fields: tuple[DerivedQueryField, ...] = ()
    filterable_fields: tuple[str, ...] | None = None
    absent_false_boolean_fields: tuple[str, ...] = ()

    @property
    def derived_by_id(self) -> dict[str, DerivedQueryField]:
        """Return definition-owned reducers separately from stored field slots."""

        return {field.field_id: field for field in self.derived_fields}

    def resolve_field_id(self, name: str) -> str | None:
        """Resolve one canonical query field or immutable query alias."""

        if name in self.root_fields or name in self.child_fields or name in self.derived_by_id:
            return name
        return next((alias.field_id for alias in self.aliases if alias.name == name), None)


@dataclass(frozen=True)
class SelectionProfile:
    """Winner selection before threshold filtering, capped by v1 limits."""

    profile_id: str
    selection_terms: tuple[SortTerm, ...]
    context_dimensions: tuple[str, ...]


@dataclass(frozen=True)
class CustomImportDefinition:
    """Fully validated, immutable declaration shared across engine entry points."""

    definition_revision: int
    schema_revision: int
    refresh_mode: str
    root_logical_key: tuple[str, ...]
    entity_field: str
    source_streams: tuple[SourceStream, ...]
    root_fields: tuple[Field, ...]
    child_fields: tuple[Field, ...]
    child_collections: tuple[ChildCollection, ...]
    child_memberships: tuple[ChildMembership, ...]
    aliases: tuple[FieldAlias, ...]
    query: QueryContract
    selection_profiles: tuple[SelectionProfile, ...]
    canonical: str
    digest: str
    schema_canonical: str
    schema_digest: str
    storage_profile: str | None = None

    @property
    def fields(self) -> tuple[Field, ...]:
        """Return every declared root and child field in stable slot order."""
        return (*self.root_fields, *self.child_fields)

    @property
    def fields_by_id(self) -> dict[str, Field]:
        """Return declared fields indexed by their globally stable identifier."""
        return {field.field_id: field for field in self.fields}

    @property
    def collections_by_name(self) -> dict[str, ChildCollection]:
        """Return child collection declarations indexed by name."""
        return {collection.name: collection for collection in self.child_collections}

    @classmethod
    def from_json(
        cls,
        serialized: str | bytes,
        *,
        previous: CustomImportDefinition | None = None,
    ) -> CustomImportDefinition:
        """Parse a bounded JSON definition and optionally validate its revision."""
        return cls.from_mapping(load_json_definition(serialized), previous=previous)

    @classmethod
    def from_yaml(
        cls,
        serialized: str | bytes,
        *,
        previous: CustomImportDefinition | None = None,
    ) -> CustomImportDefinition:
        """Parse a bounded YAML definition and optionally validate its revision."""
        return cls.from_mapping(load_yaml_definition(serialized), previous=previous)

    @classmethod
    def from_mapping(
        cls,
        definition_value: Mapping[str, Any],
        *,
        previous: CustomImportDefinition | None = None,
    ) -> CustomImportDefinition:
        """Parse an in-memory declaration into its immutable v1 representation."""
        definition = _parse_definition_header(_validate_wire_value(definition_value))
        parsed = _parse_definition_contents(definition)
        if previous is not None:
            _validate_revision_transition(previous, parsed)
        return parsed


def _parse_definition_header(definition_value: Mapping[str, Any]) -> Mapping[str, Any]:
    definition = _mapping(
        definition_value,
        "definition",
        keys={
            "contract",
            "revision",
            "refresh_mode",
            "streams",
            "schema",
            "child_memberships",
            "aliases",
            "query",
            "selection_profiles",
            "storage_profile",
        },
    )
    if _required(definition, "contract", "definition") != CONTRACT_VERSION:
        raise DefinitionError(f"definition.contract must equal {CONTRACT_VERSION}")
    return definition


def _parse_definition_contents(definition: Mapping[str, Any]) -> CustomImportDefinition:
    definition_revision, schema_revision = _parse_revision_numbers(definition)
    refresh_mode = _parse_refresh_mode(definition)
    schema = _mapping(
        _required(definition, "schema", "definition"),
        "definition.schema",
        keys={"root", "children"},
    )
    root_schema, root_fields, root_logical_key, entity_field = _parse_root(
        _required(schema, "root", "definition.schema")
    )
    child_collections, child_fields = _parse_children(schema.get("children", []), root_fields, root_logical_key)
    _validate_field_identity(root_fields, child_fields)
    child_memberships = (
        _parse_child_memberships(definition["child_memberships"], child_collections, child_fields)
        if "child_memberships" in definition
        else ()
    )
    source_streams = _parse_streams(
        _required(definition, "streams", "definition"),
        {collection.name for collection in child_collections},
    )
    aliases = _parse_aliases(definition.get("aliases", {}), source_streams, root_fields, child_fields)
    query = _parse_query(definition.get("query", {}), root_fields, child_fields, child_collections)
    selection_profiles = _parse_profiles(definition.get("selection_profiles", []), query, (*root_fields, *child_fields))
    _validate_entity_selection(query, selection_profiles, root_logical_key, entity_field)
    if query.absent_false_boolean_fields and any(profile.context_dimensions for profile in selection_profiles):
        raise DefinitionError("absent_false_boolean_fields cannot be used with context selection profiles")
    storage_profile = definition.get("storage_profile")
    if "storage_profile" in definition and storage_profile not in (
        ROOTED_CHILD_TEXT_STORAGE_PROFILE,
        ROOT_BOOLEAN_TRUE_STORAGE_PROFILE,
    ):
        raise DefinitionError("definition.storage_profile is unsupported")
    schema_by_scope = {"root": root_schema, "children": schema.get("children", [])}
    return CustomImportDefinition(
        definition_revision=definition_revision,
        schema_revision=schema_revision,
        refresh_mode=refresh_mode,
        root_logical_key=root_logical_key,
        entity_field=entity_field,
        source_streams=source_streams,
        root_fields=root_fields,
        child_fields=child_fields,
        child_collections=child_collections,
        child_memberships=child_memberships,
        aliases=aliases,
        query=query,
        selection_profiles=selection_profiles,
        canonical=canonical_json(definition),
        digest=canonical_sha256(definition),
        schema_canonical=canonical_json(schema_by_scope),
        schema_digest=canonical_sha256(schema_by_scope, domain="schema"),
        storage_profile=storage_profile,
    )


def _parse_revision_numbers(definition: Mapping[str, Any]) -> tuple[int, int]:
    revision = _mapping(
        _required(definition, "revision", "definition"),
        "definition.revision",
        keys={"definition", "schema"},
    )
    definition_revision = _integer(
        _required(revision, "definition", "definition.revision"),
        "definition.revision.definition",
        minimum=1,
        maximum=MAX_REVISION_NUMBER,
    )
    schema_revision = _integer(
        _required(revision, "schema", "definition.revision"),
        "definition.revision.schema",
        minimum=1,
        maximum=MAX_REVISION_NUMBER,
    )
    return definition_revision, schema_revision


def _parse_refresh_mode(definition: Mapping[str, Any]) -> str:
    refresh_mode = _required(definition, "refresh_mode", "definition")
    if not isinstance(refresh_mode, str) or refresh_mode not in _REFRESH_MODES:
        raise DefinitionError("definition.refresh_mode must be upsert or snapshot")
    return refresh_mode


def _parse_root(
    root_value: Any,
) -> tuple[Mapping[str, Any], tuple[Field, ...], tuple[str, ...], str]:
    root_schema = _mapping(root_value, "definition.schema.root", keys={"logical_key", "entity", "fields"})
    root_fields = _parse_fields(
        _required(root_schema, "fields", "definition.schema.root"),
        "definition.schema.root.fields",
    )
    root_fields_by_id = {field.field_id: field for field in root_fields}
    logical_key_field_ids = tuple(
        _identifier(field_id, "definition.schema.root.logical_key")
        for field_id in _array(
            _required(root_schema, "logical_key", "definition.schema.root"),
            "definition.schema.root.logical_key",
        )
    )
    if not logical_key_field_ids or len(logical_key_field_ids) != len(set(logical_key_field_ids)):
        raise DefinitionError("definition.schema.root.logical_key must be a non-empty unique array")
    for field_id in logical_key_field_ids:
        field = root_fields_by_id.get(field_id)
        if field is None or field.nullable:
            raise DefinitionError("root logical-key fields must be declared required root fields")
    entity_mapping = _mapping(
        _required(root_schema, "entity", "definition.schema.root"),
        "definition.schema.root.entity",
        keys={"adapter", "field"},
    )
    if _required(entity_mapping, "adapter", "definition.schema.root.entity") != "npi":
        raise DefinitionError("definition.schema.root.entity.adapter must be npi in v1")
    entity_field = _identifier(
        _required(entity_mapping, "field", "definition.schema.root.entity"),
        "definition.schema.root.entity.field",
    )
    entity_field_definition = root_fields_by_id.get(entity_field)
    if (
        entity_field_definition is None
        or entity_field_definition.nullable
        or entity_field_definition.value_type != "string"
    ):
        raise DefinitionError("the NPI entity field must be a required root string")
    return root_schema, root_fields, logical_key_field_ids, entity_field


def _parse_children(
    child_definitions_value: Any,
    root_fields: tuple[Field, ...],
    root_key_field_ids: tuple[str, ...],
) -> tuple[tuple[ChildCollection, ...], tuple[Field, ...]]:
    child_definitions = _array(child_definitions_value, "definition.schema.children")
    if len(child_definitions) > MAX_CHILD_COLLECTIONS:
        raise DefinitionError("definition.schema.children exceeds the v1 limit")
    root_fields_by_id = {field.field_id: field for field in root_fields}
    child_collections: list[ChildCollection] = []
    child_field_definitions: list[Field] = []
    for ordinal, child_definition_value in enumerate(child_definitions):
        path = f"definition.schema.children[{ordinal}]"
        child_collection, collection_fields = _parse_child_collection(
            child_definition_value,
            path,
            root_fields_by_id,
            root_key_field_ids,
        )
        child_collections.append(child_collection)
        child_field_definitions.extend(collection_fields)
    if len({collection.name for collection in child_collections}) != len(child_collections):
        raise DefinitionError("child collection names must be unique")
    return tuple(child_collections), tuple(child_field_definitions)


def _parse_child_memberships(
    raw: Any, collections: tuple[ChildCollection, ...], fields: tuple[Field, ...]
) -> tuple[ChildMembership, ...]:
    entries = _array(raw, "definition.child_memberships")
    if not 1 <= len(entries) <= 8:
        raise DefinitionError("child_memberships must contain one to eight associations")
    memberships = tuple(_parse_membership_entry(entry, collections, fields) for entry in entries)
    if len(set(memberships)) != len(memberships):
        raise DefinitionError("child_memberships cannot repeat an association")
    return memberships


def _parse_membership_entry(
    raw: Any, collections: tuple[ChildCollection, ...], fields: tuple[Field, ...]
) -> ChildMembership:
    document = _mapping(
        raw, "definition.child_membership", keys={"outer_collection", "inner_collection", "key_mapping"}
    )
    outer_name = _identifier(_required(document, "outer_collection", "definition.child_membership"), "outer_collection")
    inner_name = _identifier(_required(document, "inner_collection", "definition.child_membership"), "inner_collection")
    by_name = {collection.name: collection for collection in collections}
    if outer_name == inner_name or outer_name not in by_name or inner_name not in by_name:
        raise DefinitionError("child_membership requires two declared sibling collections")
    outer, inner = by_name[outer_name], by_name[inner_name]
    mapping = _array(_required(document, "key_mapping", "definition.child_membership"), "child_membership.key_mapping")
    if len(mapping) != len(outer.child_key):
        raise DefinitionError("child_membership must map the complete outer child key")
    fields_by_id = {field.field_id: field for field in fields}
    pairs: list[tuple[str, str]] = []
    for ordinal, mapping_entry in enumerate(mapping):
        pair = _mapping(mapping_entry, f"child_membership.key_mapping[{ordinal}]", keys={"outer_field", "inner_field"})
        outer_field = _identifier(_required(pair, "outer_field", "child_membership.key_mapping"), "outer_field")
        inner_field = _identifier(_required(pair, "inner_field", "child_membership.key_mapping"), "inner_field")
        if (
            outer_field != outer.child_key[ordinal]
            or inner_field not in inner.child_key
            or inner_field in (previous_inner for _, previous_inner in pairs)
            or fields_by_id[outer_field].value_type != fields_by_id[inner_field].value_type
            or fields_by_id[outer_field].value_type not in {"string", "integer"}
        ):
            raise DefinitionError("child_membership key mapping is incompatible")
        pairs.append((outer_field, inner_field))
    return ChildMembership(outer_name, inner_name, tuple(pairs))


def _parse_child_collection(
    child_definition_value: Any,
    path: str,
    root_fields_by_id: Mapping[str, Field],
    root_key_field_ids: tuple[str, ...],
) -> tuple[ChildCollection, tuple[Field, ...]]:
    child_mapping = _mapping(child_definition_value, path, keys={"name", "parent_key", "child_key", "fields"})
    collection_name = _identifier(_required(child_mapping, "name", path), f"{path}.name")
    collection_fields = _parse_fields(
        _required(child_mapping, "fields", path),
        f"{path}.fields",
        collection=collection_name,
    )
    child_fields_by_id = {field.field_id: field for field in collection_fields}
    parent_key = _parse_parent_key(
        child_mapping,
        path,
        child_fields_by_id,
        root_fields_by_id,
        root_key_field_ids,
    )
    child_key_field_ids = _parse_child_key(child_mapping, path, child_fields_by_id)
    return (
        ChildCollection(
            name=collection_name,
            parent_key=parent_key,
            child_key=child_key_field_ids,
        ),
        collection_fields,
    )


def _parse_parent_key(
    child_mapping: Mapping[str, Any],
    path: str,
    child_fields_by_id: Mapping[str, Field],
    root_fields_by_id: Mapping[str, Field],
    root_key_field_ids: tuple[str, ...],
) -> tuple[KeyPart, ...]:
    parent_key_definitions = _array(_required(child_mapping, "parent_key", path), f"{path}.parent_key")
    parent_key_parts: list[KeyPart] = []
    for ordinal, pair_definition_value in enumerate(parent_key_definitions):
        pair_path = f"{path}.parent_key[{ordinal}]"
        pair_mapping = _mapping(pair_definition_value, pair_path, keys={"child", "root"})
        child_field_id = _identifier(_required(pair_mapping, "child", pair_path), f"{pair_path}.child")
        root_field_id = _identifier(_required(pair_mapping, "root", pair_path), f"{pair_path}.root")
        expected_root_field_id = root_key_field_ids[ordinal] if ordinal < len(root_key_field_ids) else None
        if root_field_id != expected_root_field_id:
            raise DefinitionError("child parent_key must preserve root logical-key order")
        child_field = child_fields_by_id.get(child_field_id)
        root_field = root_fields_by_id.get(root_field_id)
        if (
            child_field is None
            or root_field is None
            or child_field.nullable
            or child_field.value_type != root_field.value_type
        ):
            raise DefinitionError("child parent keys must be required and type-compatible")
        parent_key_parts.append(KeyPart(child_field=child_field_id, root_field=root_field_id))
    if len(parent_key_parts) != len(root_key_field_ids):
        raise DefinitionError("child parent_key must cover the complete root logical key")
    return tuple(parent_key_parts)


def _parse_child_key(
    child_mapping: Mapping[str, Any], path: str, child_fields_by_id: Mapping[str, Field]
) -> tuple[str, ...]:
    child_key_field_ids = tuple(
        _identifier(field_id, f"{path}.child_key")
        for field_id in _array(_required(child_mapping, "child_key", path), f"{path}.child_key")
    )
    if (
        not child_key_field_ids
        or len(child_key_field_ids) > 3
        or len(child_key_field_ids) != len(set(child_key_field_ids))
    ):
        raise DefinitionError("child_key must contain one to three unique fields")
    if any(
        field_id not in child_fields_by_id or child_fields_by_id[field_id].nullable for field_id in child_key_field_ids
    ):
        raise DefinitionError("child-key fields must be declared required child fields")
    return child_key_field_ids


def _parse_fields(raw: Any, path: str, *, collection: str | None = None) -> tuple[Field, ...]:
    fields: list[Field] = []
    for ordinal, raw_field in enumerate(_array(raw, path)):
        item_path = f"{path}[{ordinal}]"
        field = _mapping(
            raw_field,
            item_path,
            keys={"id", "slot", "type", "nullable", "projection_slot"},
        )
        value_type = _required(field, "type", item_path)
        if not isinstance(value_type, str) or value_type not in _FIELD_TYPES:
            raise DefinitionError(f"{item_path}.type is not a v1 scalar type")
        nullable = _required(field, "nullable", item_path)
        if not isinstance(nullable, bool):
            raise DefinitionError(f"{item_path}.nullable must be a boolean")
        projection = field.get("projection_slot")
        if projection is not None:
            projection = _integer(projection, f"{item_path}.projection_slot", minimum=1, maximum=20)
        fields.append(
            Field(
                field_id=_identifier(_required(field, "id", item_path), f"{item_path}.id"),
                field_slot=_integer(
                    _required(field, "slot", item_path),
                    f"{item_path}.slot",
                    minimum=1,
                    maximum=32767,
                ),
                value_type=value_type,
                nullable=nullable,
                projection_slot=projection,
                collection=collection,
            )
        )
    return tuple(fields)


def _validate_field_identity(root_fields: tuple[Field, ...], child_fields: tuple[Field, ...]) -> None:
    fields = (*root_fields, *child_fields)
    if not root_fields:
        raise DefinitionError("schema.root.fields must not be empty")
    ids = [field.field_id for field in fields]
    slots = [field.field_slot for field in fields]
    projections = [field.projection_slot for field in fields if field.projection_slot is not None]
    if len(ids) != len(set(ids)) or len(slots) != len(set(slots)):
        raise DefinitionError("field ids and stable field slots must be unique")
    if len(projections) != len(set(projections)) or len(projections) > MAX_HOT_FIELDS:
        raise DefinitionError("hot projection slots must be unique and capped at 20")


def _parse_streams(raw: Any, child_names: set[str]) -> tuple[SourceStream, ...]:
    streams = tuple(
        _source_stream_from_mapping(raw_stream, ordinal, child_names)
        for ordinal, raw_stream in enumerate(_array(raw, "definition.streams"))
    )
    if not streams or len({stream.stream_id for stream in streams}) != len(streams):
        raise DefinitionError("streams must be non-empty with unique ids")
    _validate_stream_coverage(streams, child_names)
    return streams


def _source_stream_from_mapping(raw_stream: Any, ordinal: int, child_names: set[str]) -> SourceStream:
    """Parse one declared root or child stream and validate its local shape."""

    path = f"definition.streams[{ordinal}]"
    stream = _mapping(
        raw_stream,
        path,
        keys={"id", "kind", "child", "format", "compression", "record_path", "snapshot_token", "duplicate_policy"},
    )
    kind = _required(stream, "kind", path)
    if not isinstance(kind, str) or kind not in {"root", "child"}:
        raise DefinitionError(f"{path}.kind must be root or child")
    child = stream.get("child")
    if kind == "root" and child is not None:
        raise DefinitionError("root streams cannot declare child")
    duplicate_policy = stream.get("duplicate_policy", "reject")
    if "duplicate_policy" in stream and kind == "root":
        raise DefinitionError("root streams cannot declare duplicate_policy")
    if not isinstance(duplicate_policy, str) or duplicate_policy not in {"reject", "collapse_identical"}:
        raise DefinitionError(f"{path}.duplicate_policy must be reject or collapse_identical")
    if kind == "child":
        child = _identifier(child, f"{path}.child")
        if child not in child_names:
            raise DefinitionError(f"{path}.child is not declared")
    format_name = _required(stream, "format", path)
    compression = _required(stream, "compression", path)
    if (
        not isinstance(format_name, str)
        or not isinstance(compression, str)
        or format_name not in _FORMATS
        or compression not in _COMPRESSIONS
    ):
        raise DefinitionError(f"{path} declares an unsupported format or compression")
    if format_name == "xml":
        record_path = _identifier(_required(stream, "record_path", path), f"{path}.record_path")
    elif "record_path" in stream:
        raise DefinitionError(f"{path}.record_path is only valid for XML streams")
    else:
        record_path = None
    return SourceStream(
        stream_id=_identifier(_required(stream, "id", path), f"{path}.id"),
        record_kind=kind,
        child_collection=child,
        format=format_name,
        compression=compression,
        record_path=record_path,
        snapshot_token=_identifier(_required(stream, "snapshot_token", path), f"{path}.snapshot_token"),
        duplicate_policy=duplicate_policy,
    )


def _validate_stream_coverage(streams: tuple[SourceStream, ...], child_names: set[str]) -> None:
    """Require one root stream and exactly one stream for each child collection."""

    root_streams = [stream for stream in streams if stream.record_kind == "root"]
    child_collection_names = [stream.child_collection for stream in streams if stream.record_kind == "child"]
    if (
        len(root_streams) != 1
        or set(child_collection_names) != child_names
        or len(child_collection_names) != len(child_names)
    ):
        raise DefinitionError("v1 requires exactly one root stream and one stream per child collection")


def _parse_aliases(
    raw: Any,
    streams: tuple[SourceStream, ...],
    root_fields: tuple[Field, ...],
    child_fields: tuple[Field, ...],
) -> tuple[FieldAlias, ...]:
    aliases = _mapping(raw, "definition.aliases", keys={stream.stream_id for stream in streams})
    root_ids = {field.field_id for field in root_fields}
    field_ids_by_child_collection = {field.collection: set() for field in child_fields}
    for field in child_fields:
        field_ids_by_child_collection[field.collection].add(field.field_id)
    parsed_aliases: list[FieldAlias] = []
    for stream in streams:
        labels = aliases.get(stream.stream_id, {})
        if not isinstance(labels, Mapping):
            raise DefinitionError(f"definition.aliases.{stream.stream_id} must be an object")
        permitted = root_ids if stream.record_kind == "root" else field_ids_by_child_collection[stream.child_collection]
        for label, field_id in labels.items():
            try:
                label = validate_source_label(label)
            except _SourceTextValidationError as exc:
                raise DefinitionError("source aliases must be bounded printable text") from exc
            field_id = _identifier(field_id, f"definition.aliases.{stream.stream_id}.{label}")
            if field_id not in permitted:
                raise DefinitionError("a source alias must target a field in its stream scope")
            parsed_aliases.append(FieldAlias(stream.stream_id, label, field_id))
    return tuple(sorted(parsed_aliases, key=lambda alias: (alias.stream_id, alias.source_label)))


_QUERY_KEYS = {
    "root_fields",
    "child",
    "order",
    "aliases",
    "sortable_fields",
    "filterable_fields",
    "entity_selection",
    "derived_fields",
    "absent_false_boolean_fields",
}


def _parse_absent_false_boolean_fields(
    raw: object,
    root_fields: tuple[Field, ...],
    root_query_fields: tuple[str, ...],
    *,
    has_grouped_selection: bool,
) -> tuple[str, ...]:
    """Parse root boolean query fields where absent or non-true values evaluate as false."""

    identifiers = tuple(
        _identifier(field_id, "definition.query.absent_false_boolean_fields")
        for field_id in _array(raw, "definition.query.absent_false_boolean_fields")
    )
    if not identifiers:
        return ()
    if has_grouped_selection:
        raise DefinitionError("absent_false_boolean_fields cannot be combined with entity_selection")
    if len(identifiers) != len(set(identifiers)):
        raise DefinitionError("absent_false_boolean_fields must be unique")
    root_fields_by_id = {field.field_id: field for field in root_fields}
    exposed_root_ids = set(root_query_fields)
    for field_id in identifiers:
        field = root_fields_by_id.get(field_id)
        if (
            field is None
            or field.value_type != "boolean"
            or field.projection_slot is None
            or field_id not in exposed_root_ids
        ):
            raise DefinitionError("absent_false_boolean_fields must select exposed root boolean fields")
    return identifiers


def _parse_query(
    raw: Any,
    root_fields: tuple[Field, ...],
    child_fields: tuple[Field, ...],
    children: tuple[ChildCollection, ...],
) -> QueryContract:
    """Parse the projected query surface, aliases, and result ordering."""

    query = _mapping(raw, "definition.query", keys=_QUERY_KEYS)
    root_query_fields, child_collection, query_child_fields = _parse_query_exposure(
        query, root_fields, child_fields, children
    )
    selection = (
        _parse_entity_selection(query["entity_selection"], root_fields, root_query_fields)
        if "entity_selection" in query
        else None
    )
    derived_fields = parse_derived_fields(
        query.get("derived_fields", []),
        root_fields,
        child_fields,
        children,
        root_query_fields,
        child_collection,
        query_child_fields,
        selection,
    )
    derived_ids = {field.field_id for field in derived_fields}
    permitted_field_ids = set(root_query_fields) | set(query_child_fields) | derived_ids
    order_terms, query_aliases, sortable_fields, filterable_fields = _parse_query_permissions(
        query,
        permitted_field_ids,
        {field.field_id for field in (*root_fields, *child_fields)} | derived_ids,
        selection is not None,
    )
    absent_false_boolean_fields = _parse_absent_false_boolean_fields(
        query.get("absent_false_boolean_fields", []),
        root_fields,
        root_query_fields,
        has_grouped_selection=selection is not None,
    )
    return QueryContract(
        root_query_fields,
        child_collection,
        query_child_fields,
        order_terms,
        query_aliases,
        sortable_fields,
        selection,
        derived_fields,
        filterable_fields,
        absent_false_boolean_fields,
    )


def _parse_query_permissions(query, permitted_field_ids, canonical_field_ids, has_grouped_selection):
    """Keep explicit filtering and result-order grants distinct from source exposure."""

    order_terms = _parse_sort_terms(
        query.get("order", []),
        "definition.query.order",
        maximum=MAX_GROUPED_ORDER_TERMS if has_grouped_selection else MAX_ORDER_TERMS,
    )
    if any(term.field_id not in permitted_field_ids for term in order_terms):
        raise DefinitionError("query order terms must use permitted query fields")
    sortable_fields = _parse_sortable_fields(query.get("sortable_fields", []), permitted_field_ids)
    filterable_fields = (
        _parse_filterable_fields(query.get("filterable_fields"), permitted_field_ids)
        if "filterable_fields" in query
        else None
    )
    if filterable_fields is not None and any(term.field_id not in sortable_fields for term in order_terms):
        raise DefinitionError("explicit query ordering must use sortable fields")
    aliases = _parse_query_aliases(
        query.get("aliases", {}), permitted=permitted_field_ids, canonical_field_ids=canonical_field_ids
    )
    return order_terms, aliases, sortable_fields, filterable_fields


def _parse_filterable_fields(raw, permitted_field_ids):
    """Preserve legacy filtering unless an explicit canonical whitelist is set."""

    identifiers = tuple(
        _identifier(field_id, "definition.query.filterable_fields")
        for field_id in _array(raw, "definition.query.filterable_fields")
    )
    if len(identifiers) != len(set(identifiers)) or not set(identifiers).issubset(permitted_field_ids):
        raise DefinitionError("filterable fields must be unique permitted query fields")
    return identifiers


def _parse_query_exposure(query, root_fields, child_fields, children):
    """Resolve only stored, projected fields before admitting numeric reducers."""

    root_ids = {field.field_id for field in root_fields if field.projection_slot is not None}
    child_by_collection: dict[str, set[str]] = {}
    for field in child_fields:
        if field.projection_slot is not None:
            child_by_collection.setdefault(field.collection, set()).add(field.field_id)
    root_query_fields = tuple(
        _identifier(field_id, "definition.query.root_fields")
        for field_id in _array(query.get("root_fields", []), "definition.query.root_fields")
    )
    if len(root_query_fields) != len(set(root_query_fields)) or not set(root_query_fields).issubset(root_ids):
        raise DefinitionError("query root fields must be unique projected root fields")
    child_collection, query_child_fields = _parse_query_child(query.get("child"), child_by_collection, children)
    return root_query_fields, child_collection, query_child_fields


def _parse_entity_selection(raw, root_fields, query_fields) -> EntitySelection:
    """Admit only bounded, projected, required root selection dimensions."""

    keys = {"contract", "field", "default", "family_dimension", "by_value_profile", "default_profile"}
    selection = _mapping(raw, "definition.query.entity_selection", keys=keys)
    if set(selection) != keys or selection["contract"] != "custom-import/grouped-entity-selection/v1":
        raise DefinitionError("entity selection contract is invalid")
    dimension = _mapping(selection["family_dimension"], "entity selection family dimension", keys={"field", "values"})
    if set(dimension) != {"field", "values"} or selection["default"] != "max_per_entity":
        raise DefinitionError("entity selection dimensions are invalid")
    selected = EntitySelection(
        _identifier(selection["field"], "entity selection field"),
        _identifier(dimension["field"], "entity selection group field"),
        tuple(_array(dimension["values"], "entity selection group values")),
        _identifier(selection["by_value_profile"], "entity selection by-value profile"),
        _identifier(selection["default_profile"], "entity selection default profile"),
    )
    try:
        has_valid_groups = 1 <= len(selected.group_values) <= 2 and all(
            type(group) is str and group and "\x00" not in group and len(group.encode("utf-8")) <= 2048
            for group in selected.group_values
        )
    except UnicodeEncodeError:
        has_valid_groups = False
    if not has_valid_groups:
        raise DefinitionError("entity selection group values must be bounded nonempty strings")
    if len(set(selected.group_values)) != len(selected.group_values):
        raise DefinitionError("entity selection group values must be distinct")
    fields_by_id = {field.field_id: field for field in root_fields}
    for field_id, value_type in ((selected.field_id, "integer"), (selected.group_field_id, "string")):
        field = fields_by_id.get(field_id)
        if field is None or field.nullable or field.value_type != value_type or field_id not in query_fields:
            raise DefinitionError("entity selection fields must be required projected root query fields")
    return selected


def _validate_entity_selection(query, profiles, root_key, entity_field) -> None:
    """Require exact root grain and the two definition-owned profile roles."""

    selected = query.entity_selection
    if selected is None:
        return
    expected_keys = {entity_field, selected.field_id, selected.group_field_id}
    if len(expected_keys) != 3 or len(root_key) != 3 or set(root_key) != expected_keys:
        raise DefinitionError("entity selection requires the complete entity, selection, and group root key")
    profiles_by_id = {profile.profile_id: profile for profile in profiles}
    if len(profiles) != 2 or set(profiles_by_id) != {selected.by_value_profile, selected.default_profile}:
        raise DefinitionError("entity selection admits exactly two distinct root profiles")
    by_value = profiles_by_id[selected.by_value_profile]
    latest = profiles_by_id[selected.default_profile]
    if (
        by_value.context_dimensions != (selected.field_id, selected.group_field_id)
        or by_value.selection_terms
        or latest.context_dimensions
        or latest.selection_terms != (SortTerm(selected.field_id, "desc", "last"),)
    ):
        raise DefinitionError("entity selection profile roles are invalid")


def _parse_query_child(
    raw_child: object,
    child_field_ids_by_collection: Mapping[str | None, set[str]],
    children: tuple[ChildCollection, ...],
) -> tuple[str | None, tuple[str, ...]]:
    """Parse the optional single child collection exposed to queries."""

    if raw_child is None:
        return None, ()
    child = _mapping(raw_child, "definition.query.child", keys={"collection", "fields"})
    child_collection = _identifier(
        _required(child, "collection", "definition.query.child"),
        "definition.query.child.collection",
    )
    if child_collection not in {collection.name for collection in children}:
        raise DefinitionError("query child collection is not declared")
    query_child_fields = tuple(
        _identifier(field_id, "definition.query.child.fields")
        for field_id in _array(
            _required(child, "fields", "definition.query.child"),
            "definition.query.child.fields",
        )
    )
    if len(query_child_fields) != len(set(query_child_fields)) or not set(query_child_fields).issubset(
        child_field_ids_by_collection.get(child_collection, set())
    ):
        raise DefinitionError("query child fields must be unique projected fields in one collection")
    return child_collection, query_child_fields


def _parse_sortable_fields(raw: object, permitted_field_ids: set[str]) -> tuple[str, ...]:
    """Parse fields opted into request-selected ordering."""

    sortable_fields = tuple(
        _identifier(field_id, "definition.query.sortable_fields")
        for field_id in _array(raw, "definition.query.sortable_fields")
    )
    if len(sortable_fields) != len(set(sortable_fields)) or not set(sortable_fields).issubset(permitted_field_ids):
        raise DefinitionError("query sortable fields must be unique permitted query fields")
    return sortable_fields


def _parse_query_aliases(
    raw: Any,
    *,
    permitted: set[str],
    canonical_field_ids: set[str],
) -> tuple[QueryAlias, ...]:
    if not isinstance(raw, Mapping):
        raise DefinitionError("definition.query.aliases must be an object")
    aliases: list[QueryAlias] = []
    for raw_name, raw_field_id in raw.items():
        name = _identifier(raw_name, "definition.query.aliases")
        field_id = _identifier(raw_field_id, f"definition.query.aliases.{name}")
        if name in canonical_field_ids:
            raise DefinitionError("query aliases cannot collide with canonical field ids")
        if field_id not in permitted:
            raise DefinitionError("query aliases must target permitted query fields")
        aliases.append(QueryAlias(name, field_id))
    return tuple(sorted(aliases, key=lambda alias: alias.name))


def _parse_profiles(raw: Any, query: QueryContract, fields: tuple[Field, ...]) -> tuple[SelectionProfile, ...]:
    profile_definitions = _array(raw, "definition.selection_profiles")
    if len(profile_definitions) > MAX_SELECTION_PROFILES:
        raise DefinitionError("selection profile count exceeds v1 limit")
    projected_field_ids = {field.field_id for field in fields if field.projection_slot is not None}
    permitted = set(query.root_fields) | set(query.child_fields)
    profiles: list[SelectionProfile] = []
    for ordinal, raw_profile in enumerate(profile_definitions):
        path = f"definition.selection_profiles[{ordinal}]"
        profile = _mapping(raw_profile, path, keys={"id", "selection", "context_dimensions"})
        terms = _parse_sort_terms(
            _required(profile, "selection", path),
            f"{path}.selection",
            maximum=MAX_SELECTION_TERMS,
        )
        dimensions = tuple(
            _identifier(field_id, f"{path}.context_dimensions")
            for field_id in _array(profile.get("context_dimensions", []), f"{path}.context_dimensions")
        )
        if len(dimensions) > MAX_CONTEXT_DIMENSIONS or len(dimensions) != len(set(dimensions)):
            raise DefinitionError("profile context dimensions must contain at most two unique fields")
        references = {term.field_id for term in terms} | set(dimensions)
        if not references.issubset(projected_field_ids) or not references.issubset(permitted):
            raise DefinitionError("profile fields must be projected and use the one permitted query context")
        profiles.append(
            SelectionProfile(
                profile_id=_identifier(_required(profile, "id", path), f"{path}.id"),
                selection_terms=terms,
                context_dimensions=dimensions,
            )
        )
    if len({profile.profile_id for profile in profiles}) != len(profiles):
        raise DefinitionError("selection profile ids must be unique")
    return tuple(profiles)


def _parse_sort_terms(raw: Any, path: str, *, maximum: int) -> tuple[SortTerm, ...]:
    values = _array(raw, path)
    if len(values) > maximum:
        raise DefinitionError(f"{path} exceeds the v1 term limit")
    terms: list[SortTerm] = []
    for ordinal, raw_term in enumerate(values):
        term_path = f"{path}[{ordinal}]"
        term = _mapping(raw_term, term_path, keys={"field", "direction", "nulls"})
        direction = _required(term, "direction", term_path)
        nulls = _required(term, "nulls", term_path)
        if (
            not isinstance(direction, str)
            or not isinstance(nulls, str)
            or direction not in _DIRECTIONS
            or nulls not in _NULLS
        ):
            raise DefinitionError(f"{term_path} has invalid direction or null ordering")
        terms.append(
            SortTerm(
                field_id=_identifier(_required(term, "field", term_path), f"{term_path}.field"),
                direction=direction,
                nulls=nulls,
            )
        )
    if len({term.field_id for term in terms}) != len(terms):
        raise DefinitionError(f"{path} cannot repeat a field")
    return tuple(terms)


def _validate_revision_transition(previous: CustomImportDefinition, current: CustomImportDefinition) -> None:
    if current.definition_revision <= previous.definition_revision:
        raise DefinitionError("definition revision must increase")
    if current.schema_digest != previous.schema_digest and current.schema_revision <= previous.schema_revision:
        raise DefinitionError("schema/key/type/relationship changes require a new schema revision")
    if current.schema_digest == previous.schema_digest and current.schema_revision != previous.schema_revision:
        raise DefinitionError("unchanged schema must retain its schema revision")
    field_id_by_previous_slot = {field.field_slot: field.field_id for field in previous.fields}
    field_id_by_current_slot = {field.field_slot: field.field_id for field in current.fields}
    if any(
        field_id_by_current_slot.get(slot) not in {None, field_id}
        for slot, field_id in field_id_by_previous_slot.items()
    ):
        raise DefinitionError("stable field slots cannot be rebound")
    slot_by_previous_field_id = {field.field_id: field.field_slot for field in previous.fields}
    slot_by_current_field_id = {field.field_id: field.field_slot for field in current.fields}
    if any(
        slot_by_current_field_id[field_id] != slot
        for field_id, slot in slot_by_previous_field_id.items()
        if field_id in slot_by_current_field_id
    ):
        raise DefinitionError("stable field slots cannot be rebound")
    previous_field_id_by_query_alias = {alias.name: alias.field_id for alias in previous.query.aliases}
    current_field_id_by_query_alias = {alias.name: alias.field_id for alias in current.query.aliases}
    if any(
        current_field_id_by_query_alias.get(name) != field_id
        for name, field_id in previous_field_id_by_query_alias.items()
    ):
        raise DefinitionError("published query aliases cannot be removed or rebound")
