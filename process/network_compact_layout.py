# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Schema-qualified coordinates for immutable published network snapshots."""

import json
import re
from dataclasses import asdict, dataclass
from uuid import UUID

INDEPENDENT_STORAGE_KEY = "network_storage"
INDEPENDENT_STORAGE = "independent-v1"


def is_independent_network_candidate(candidate):
    """Return whether the candidate owns its complete network serving storage."""
    generations = candidate.get("source_generations") or {}
    if isinstance(generations, str):
        generations = json.loads(generations)
    return generations.get(INDEPENDENT_STORAGE_KEY) == INDEPENDENT_STORAGE


def compact_identifier(name):
    """Quote one strict physical identifier without accepting SQL fragments."""
    if type(name) is not str or re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,62}", name) is None:
        raise ValueError("Compact relation identifier is invalid")
    return '"' + name + '"'


OPTIONAL_ADDRESS_COLUMN_DEFAULTS: tuple[tuple[str, str], ...] = (
    ("county_fips", "NULL::text"),
    ("building_key", "NULL::varchar(128)"),
    ("global_logit", "NULL::real"),
    ("payer_positive_logits", "NULL::jsonb"),
    ("confidence_tier", "NULL::smallint"),
    ("distinct_payer_count", "0::integer"),
    ("distinct_fhir_payer_count", "0::integer"),
    ("distinct_mrf_only_payer_count", "0::integer"),
    ("fhir_payer_credit", "0::numeric(6,2)"),
    ("mrf_only_payer_credit", "0::numeric(6,2)"),
    ("is_hospital_facility", "FALSE::boolean"),
    ("is_telehealth_only", "FALSE::boolean"),
    ("min_payer_npi_location_count", "NULL::integer"),
)


def with_optional_address_county(rows):
    """Use the office's own county_fips, or a typed NULL if its heap predates that column."""
    # PostgreSQL resolves the unqualified county_fips in each inner SELECT against its own heap first.
    return f"SELECT office.* FROM (VALUES (NULL::text)) AS legacy(county_fips) CROSS JOIN LATERAL ({rows}) office"


def with_optional_address_columns(rows: str, requested_columns: tuple[str, ...] | None = None) -> str:
    """Provide typed fallback values for optional address columns absent from older heaps."""
    requested_names = None if requested_columns is None else frozenset(requested_columns)
    selected_pairs = tuple(
        (col_name, default_sql)
        for col_name, default_sql in OPTIONAL_ADDRESS_COLUMN_DEFAULTS
        if requested_names is None or col_name in requested_names
    )
    if not selected_pairs:
        return rows
    values_sql = ",".join(default_sql for _col_name, default_sql in selected_pairs)
    names_sql = ",".join(compact_identifier(col_name) for col_name, _default_sql in selected_pairs)
    return f"SELECT office.* FROM (VALUES ({values_sql})) AS legacy({names_sql}) CROSS JOIN LATERAL ({rows}) office"


@dataclass(frozen=True)
class CompactAddressRelation:
    schema_name: str
    table_name: str

    def __post_init__(self):
        compact_identifier(self.schema_name)
        compact_identifier(self.table_name)


@dataclass(frozen=True)
class CompactEdgeArtifact:
    candidate_id: str
    schema_name: str

    def __post_init__(self):
        compact_identifier(self.schema_name)
        try:
            candidate_id = UUID(self.candidate_id) if type(self.candidate_id) is str else None
        except ValueError:
            candidate_id = None
        if (
            candidate_id is None
            or candidate_id.int == 0
            or str(candidate_id) != self.candidate_id
            or self.schema_name != "network_candidate_" + candidate_id.hex
        ):
            raise ValueError("Compact edge candidate identity is invalid")


@dataclass(frozen=True)
class CompactNetworkLayout:
    ref_map: CompactAddressRelation
    base: CompactAddressRelation
    artifacts: tuple[CompactEdgeArtifact, ...]
    custom: CompactAddressRelation | None = None

    @property
    def geo_search(self):
        """Return an optional verified search pin without changing historical serialization."""
        return getattr(self, "_geo_search", None)

    @property
    def has_geo_search_address_scores(self) -> bool:
        """Report whether the bound network_geo_search receipt uses v2+ LOO address score columns."""
        return bool(self.geo_search is not None and getattr(self, "_geo_search_has_address_scores", False))

    @property
    def has_geo_search_zip5_valid(self) -> bool:
        """Report whether the bound network_geo_search receipt populates precomputed ZCTA zip5_valid."""
        return bool(self.geo_search is not None and getattr(self, "_geo_search_has_zip5_valid", False))

    @property
    def has_geo_search_provider_facts(self) -> bool:
        """Report whether the bound network_geo_search v3 provider facts are fresh for this read."""
        return bool(self.geo_search is not None and getattr(self, "_geo_search_has_provider_facts", False))

    @property
    def has_geo_search_source_count(self) -> bool:
        """Report whether the bound network_geo_search v3 receipt populates source_count."""
        return bool(self.geo_search is not None and getattr(self, "_geo_search_has_source_count", False))

    @property
    def has_geo_search_telehealth_only(self) -> bool:
        """Report whether the bound network_geo_search v3 receipt populates is_telehealth_only."""
        return bool(self.geo_search is not None and getattr(self, "_geo_search_has_telehealth_only", False))

    @property
    def has_geo_search_office_key(self) -> bool:
        """Report whether the bound network_geo_search table exposes office_key collapse columns."""
        return bool(self.geo_search is not None and getattr(self, "_geo_search_has_office_key", False))

    @property
    def city_search(self):
        """Use the location columns only when the candidate published them."""
        return self.geo_search if getattr(self, "_city_search", False) else None

    @property
    def network_search(self):
        """Use the network id index only when the candidate published it."""
        return self.geo_search if getattr(self, "_network_search", False) else None

    @property
    def network_stats_schema(self):
        """Return the verified candidate schema owning precomputed network_stats tables."""
        return getattr(self, "_network_stats_schema", None)

    @property
    def network_stats_state_search(self):
        """Return network_stats_schema only when GIN state array indexes are published."""
        return self.network_stats_schema if getattr(self, "_network_stats_state_gin", False) else None

    @property
    def slice_contract_version(self) -> int:
        """Return the published slice storage contract version (1=edge heap, 2=office dict + int4[])."""
        return getattr(self, "_slice_contract_version", 1)

    @property
    def has_dict_network_ids(self) -> bool:
        """Report whether v2 network_office_dict persists per-office canonical network_ids arrays."""
        return self.slice_contract_version == 2 and getattr(self, "_has_dict_network_ids", False) is True

    @property
    def edge_table_name(self) -> str:
        """Return the per-artifact companion relation name for the active slice contract."""
        return "network_office_dict" if self.slice_contract_version == 2 else "network_office_edge"

    def __post_init__(self):
        if (
            type(self.ref_map) is not CompactAddressRelation
            or self.ref_map.table_name != "network_slice_ref"
            or type(self.base) is not CompactAddressRelation
            or (self.custom is not None and type(self.custom) is not CompactAddressRelation)
            or type(self.artifacts) is not tuple
            or any(type(artifact) is not CompactEdgeArtifact for artifact in self.artifacts)
        ):
            raise ValueError("Compact layout relation roles are invalid")
        candidates = tuple(artifact.candidate_id for artifact in self.artifacts)
        relations = [(self.ref_map.schema_name, self.ref_map.table_name), (self.base.schema_name, self.base.table_name)]
        relations.extend((artifact.schema_name, self.edge_table_name) for artifact in self.artifacts)
        if self.custom is not None:
            relations.append((self.custom.schema_name, self.custom.table_name))
        if candidates != tuple(sorted(set(candidates))) or len(relations) != len(set(relations)):
            raise ValueError("Compact layout relations must be unique and canonical")


def bind_compact_geo_search(layout, relation, *, sources=None):
    """Attach the search projection built from this published layout."""
    if type(layout) is not CompactNetworkLayout:
        raise ValueError("Compact layout is required")
    if layout.geo_search is not None and layout.geo_search != relation:
        raise ValueError("Compact search relation is already bound")
    if sources is not None:
        if type(sources) is not dict or type(sources.get("base")) is not dict:
            raise ValueError("Compact search inputs differ from the verified layout")
        expected_sources = json.loads(json.dumps(asdict(layout)))
        if sources != expected_sources:
            raise ValueError("Compact search inputs differ from the verified layout")
    if relation is not None:
        if (
            type(relation) is not CompactAddressRelation
            or relation.schema_name != layout.ref_map.schema_name
            or relation.table_name != "network_geo_search"
            or relation in (layout.ref_map, layout.base, layout.custom)
        ):
            raise ValueError("Compact search relation differs from its candidate")
        object.__setattr__(layout, "_geo_search", relation)
    return layout


def bind_compact_network_stats(layout, schema_name, *, state_gin: bool = True):
    """Attach the candidate schema owning precomputed network_stats tables."""
    if type(layout) is not CompactNetworkLayout:
        raise ValueError("Compact layout is required")
    if layout.network_stats_schema is not None and layout.network_stats_schema != schema_name:
        raise ValueError("Compact network stats schema is already bound")
    if schema_name is not None:
        compact_identifier(schema_name)
        if schema_name != layout.ref_map.schema_name:
            raise ValueError("Compact network stats schema differs from its candidate")
        object.__setattr__(layout, "_network_stats_schema", schema_name)
        object.__setattr__(layout, "_network_stats_state_gin", bool(state_gin))
    return layout


def _rotated_search_sources(sources, layout, candidate):
    """Treat the base a search was built from as this layout's base when both name one pinned heap."""
    from process.network_address_artifact import pinned_heap_names

    if type(sources) is not dict or type(sources.get("base")) is not dict or sources["base"] == asdict(layout.base):
        return sources
    validation = candidate["validation_json"]
    if isinstance(validation, str):
        validation = json.loads(validation)
    try:
        names = pinned_heap_names(validation["serving_readiness"].get("address_artifact"))
        built_from = CompactAddressRelation(**sources["base"])
    except TypeError, ValueError:
        return sources
    return {**sources, "base": asdict(layout.base)} if {built_from, layout.base} <= names else sources


def bind_compact_slice_contract(layout, version: int, *, has_dict_network_ids: bool = False):
    """Attach the verified slice storage contract version without altering layout serialization."""
    if type(layout) is not CompactNetworkLayout:
        raise ValueError("Compact layout is required")
    if type(version) is not int or version not in (1, 2):
        raise ValueError("Compact slice contract version is invalid")
    if version == 2 and len(layout.artifacts) > 1:
        raise ValueError("Compact slice contract v2 requires a single self-contained artifact")
    object.__setattr__(layout, "_slice_contract_version", version)
    object.__setattr__(layout, "_has_dict_network_ids", version == 2 and bool(has_dict_network_ids))
    return layout


def replace_compact_layout_base(layout, base):
    """Return a copy of layout with a rotated base while preserving bound side-channel attributes."""
    from dataclasses import replace

    updated = replace(layout, base=base)
    for attr in (
        "_slice_contract_version",
        "_has_dict_network_ids",
        "_geo_search",
        "_geo_search_has_address_scores",
        "_geo_search_has_zip5_valid",
        "_geo_search_has_provider_facts",
        "_geo_search_has_source_count",
        "_geo_search_has_telehealth_only",
        "_geo_search_has_office_key",
        "_city_search",
        "_network_search",
        "_network_stats_schema",
        "_network_stats_state_gin",
    ):
        if hasattr(layout, attr):
            object.__setattr__(updated, attr, getattr(layout, attr))
    return updated


def _bind_geo_search_receipt_flags(
    bound: CompactNetworkLayout,
    search: dict,
    validation: dict,
    *,
    v2_contract: str,
    v3_contract: str,
    geo_search_npi_current: bool,
) -> None:
    is_v3 = search.get("contract") == v3_contract
    readiness = validation["serving_readiness"]
    flags_by_attr = {
        "_city_search": readiness.get("city_search") is True,
        "_network_search": readiness.get("network_search") is True,
        "_geo_search_has_office_key": readiness.get("geo_search_office_key") is True,
        "_geo_search_has_address_scores": search.get("contract") in (v2_contract, v3_contract)
        and search.get("scores_populated", True) is True,
        "_geo_search_has_zip5_valid": is_v3 and search.get("zip5_valid_populated") is True,
        "_geo_search_has_provider_facts": is_v3
        and search.get("provider_facts_populated") is True
        and bool(geo_search_npi_current),
        "_geo_search_has_source_count": is_v3 and search.get("source_count_populated") is True,
        "_geo_search_has_telehealth_only": is_v3 and search.get("telehealth_only_populated") is True,
    }
    for attr_name, flag_value in flags_by_attr.items():
        object.__setattr__(bound, attr_name, flag_value)


def bind_compact_geo_search_candidate(layout, candidate, *, geo_search_npi_current: bool = False):
    """Bind an optional receipt after the caller authenticates candidate custody."""
    from process.network_compact_readiness import slice_contract_version
    from process.network_geo_search import CONTRACT as GEO_SEARCH_V3_CONTRACT
    from process.network_geo_search import V2_CONTRACT as GEO_SEARCH_V2_CONTRACT
    from process.network_geo_search import geo_search_receipt, geo_search_relation
    from process.network_stats_contract import has_network_stats_state_gin, network_stats_receipt, network_stats_schema

    validation_raw = candidate.get("validation_json")
    validation_obj = json.loads(validation_raw) if isinstance(validation_raw, str) else (validation_raw or {})
    serving_obj = validation_obj.get("serving_readiness") if isinstance(validation_obj, dict) else {}
    has_dict_nets = isinstance(serving_obj, dict) and serving_obj.get("office_dict_network_ids") is True
    bind_compact_slice_contract(layout, slice_contract_version(candidate), has_dict_network_ids=has_dict_nets)
    search = geo_search_receipt(candidate)
    search_sources = _rotated_search_sources(search["sources"], layout, candidate) if search is not None else None
    bound = bind_compact_geo_search(layout, geo_search_relation(candidate), sources=search_sources)
    if search is not None:
        validation = candidate["validation_json"]
        if isinstance(validation, str):
            validation = json.loads(validation)
        _bind_geo_search_receipt_flags(
            bound,
            search,
            validation,
            v2_contract=GEO_SEARCH_V2_CONTRACT,
            v3_contract=GEO_SEARCH_V3_CONTRACT,
            geo_search_npi_current=geo_search_npi_current,
        )
    stats_descriptor = network_stats_receipt(candidate)
    return bind_compact_network_stats(
        bound,
        network_stats_schema(candidate),
        state_gin=has_network_stats_state_gin(stats_descriptor),
    )
