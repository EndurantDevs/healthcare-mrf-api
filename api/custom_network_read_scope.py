# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Read-time scoping, set-based SQL relations, and membership projection for custom networks (>1.5B)."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import unicodedata
from collections.abc import Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass, replace
from typing import Any

from sanic.exceptions import Forbidden, InvalidUsage, NotFound, SanicException, ServiceUnavailable
from sqlalchemy import text

from process.network_compact_layout import (
    OPTIONAL_ADDRESS_COLUMN_DEFAULTS,
    compact_identifier,
    with_optional_address_columns,
)

STANDARD_NETWORK_ID_MAX = 1_500_000_000
logger = logging.getLogger(__name__)
CUSTOM_NETWORK_ID_MIN = 1_500_000_001
CUSTOM_NETWORK_ID_MAX = 2_147_483_647
CUSTOM_NETWORK_ADDRESS_SCORE = 65
CUSTOM_NETWORK_SCHEMA = "custom_networks"
CUSTOM_DISCOVERY_VERSION = "cn-v1"

CUSTOM_CLIENT_ID_HEADER = "X-Network-Client-Id"
CUSTOM_VERSIONS_HEADER = "X-Custom-Network-Versions"
CUSTOM_REVISION_HEADER = "X-Client-Custom-Revision"

VALID_ADDRESS_MODES = frozenset({"db_plus_csv", "csv_only"})
CUSTOM_RESERVED_PARAM_NAMES = frozenset(
    {
        "_cn_db_ids",
        "_cn_db_versions",
        "_cn_loc_ids",
        "_cn_loc_versions",
        "_cn_all_ids",
        "_cn_all_versions",
    }
)
_OPTIONAL_ADDRESS_COLUMN_NAMES = frozenset(name for name, _ in OPTIONAL_ADDRESS_COLUMN_DEFAULTS)
_PUBLIC_ROW_ORIGINS_SQL = "('base','ptg_overlay')"
_CUSTOM_EVIDENCE_PREFILTER_MAX_ROWS = 4_000
_CUSTOM_EVIDENCE_PREFILTER_FILTERED_MAX_ROWS = 15_000
_CUSTOM_BBOX_MAX_RADIUS_MILES = 25.0
_UNFILTERED_CUSTOM_SCOPE: ContextVar[CustomNetworkReadScope | None] = ContextVar(
    "_unfiltered_custom_network_scope", default=None
)


@dataclass(frozen=True, slots=True)
class CustomNetworkRequestContext:
    """Trusted custom-network request headers passed into managed read scopes."""

    client_id: str | None = None
    pinned_versions: tuple[tuple[int, int, str], ...] | None = None
    client_revision: int | None = None


@dataclass(frozen=True, slots=True)
class CustomGeoBranchContext:
    """Filter and coordinate context for building custom-network nearby SQL branches."""

    base_extra_filters: Sequence[str]
    base_plan_pos: int
    provider_search: Any
    minimum: int
    min_score: int
    score_explicit: bool
    in_lat: Any
    in_long: Any
    radius: Any
    ilike_clause: str
    taxonomy_conditions: str
    use_taxonomy_filter: bool
    primary_only: bool
    use_resolved_taxonomy_arrays: bool
    name_has_trigram: bool
    unified_cols: set[str]
    claims_scope: Any


@dataclass(frozen=True, slots=True)
class CustomGeoBranchHooks:
    """Endpoint SQL-builder callbacks for custom-network nearby branches."""

    score_ctx_cls: Any
    append_scores: Any
    build_nearby_query: Any
    exact_geo_precision: Any


@dataclass(frozen=True, slots=True)
class CustomLocationFilter:
    """Optional location-key and score filters for custom_network_location batch reads."""

    address_key: str | None = None
    address_site_key: str | None = None
    location_keys: Sequence[str] | None = None
    min_address_score: int = 0
    min_address_sources: int = 0
    unfiltered: bool = False


@dataclass(frozen=True, slots=True)
class PinnedCustomNetwork:
    """Verified custom network identity pinned to an immutable version inside a read snapshot."""

    network_id: int
    version: int
    address_mode: str
    member_count: int
    location_count: int
    display_name: str

    def __post_init__(self) -> None:
        if not CUSTOM_NETWORK_ID_MIN <= int(self.network_id) <= CUSTOM_NETWORK_ID_MAX:
            raise ValueError("custom_network_id_invalid")
        if int(self.version) < 0:
            raise ValueError("custom_network_version_invalid")
        if self.address_mode not in VALID_ADDRESS_MODES:
            raise ValueError("custom_network_address_mode_invalid")


@dataclass(frozen=True, slots=True)
class CustomNetworkReadScope:
    """Verified custom-network partition for selected or unfiltered owner-scoped provider reads."""

    client_id: str
    client_revision: int
    selected_networks: tuple[PinnedCustomNetwork, ...]
    unfiltered_networks: tuple[PinnedCustomNetwork, ...]
    base_schema: str
    base_table: str
    custom_schema: str | None = None
    custom_table: str | None = None
    has_inferred_npi: bool = True
    has_bbox_indexes: bool = False
    has_npi_score_index: bool = False
    has_npi_index: bool = False
    has_telehealth_only: bool = False

    def __post_init__(self) -> None:
        compact_identifier(self.base_schema)
        compact_identifier(self.base_table)
        if self.custom_schema is not None and self.custom_table is not None:
            compact_identifier(self.custom_schema)
            compact_identifier(self.custom_table)

    @property
    def base_relation_sql(self) -> str:
        return f"ONLY {compact_identifier(self.base_schema)}.{compact_identifier(self.base_table)}"

    @property
    def custom_shadow_relation_sql(self) -> str | None:
        if self.custom_schema is None or self.custom_table is None:
            return None
        return f"ONLY {compact_identifier(self.custom_schema)}.{compact_identifier(self.custom_table)}"

    def effective_npi_expr(self, alias: str) -> str:
        return f"COALESCE({alias}.npi, {alias}.inferred_npi)" if self.has_inferred_npi else f"{alias}.npi"

    @property
    def is_selected(self) -> bool:
        return bool(self.selected_networks)

    @property
    def is_unfiltered_owner(self) -> bool:
        return not self.selected_networks and bool(self.unfiltered_networks)

    @property
    def effective_networks(self) -> tuple[PinnedCustomNetwork, ...]:
        return self.selected_networks if self.selected_networks else self.unfiltered_networks

    @property
    def active_selected(self) -> tuple[PinnedCustomNetwork, ...]:
        return tuple(net for net in self.selected_networks if net.version > 0)

    @property
    def active_effective(self) -> tuple[PinnedCustomNetwork, ...]:
        return tuple(net for net in self.effective_networks if net.version > 0)

    @property
    def db_plus_csv_networks(self) -> tuple[PinnedCustomNetwork, ...]:
        return tuple(net for net in self.active_selected if net.address_mode == "db_plus_csv")

    @property
    def csv_location_networks(self) -> tuple[PinnedCustomNetwork, ...]:
        return tuple(net for net in self.active_selected if net.location_count > 0)

    @property
    def total_db_members(self) -> int:
        return sum(max(0, net.member_count) for net in self.db_plus_csv_networks)

    @property
    def custom_ids(self) -> tuple[int, ...]:
        return tuple(net.network_id for net in self.selected_networks)

    def fingerprint(self) -> str:
        payload = {
            "v": CUSTOM_DISCOVERY_VERSION,
            "client_id": self.client_id,
            "rev": self.client_revision,
            "sel": [(n.network_id, n.version, n.address_mode) for n in self.selected_networks],
            "unf": [(n.network_id, n.version, n.address_mode) for n in self.unfiltered_networks],
        }
        return hashlib.sha256(json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")).hexdigest()


def current_unfiltered_custom_scope() -> CustomNetworkReadScope | None:
    """Return the active unfiltered owner custom-network scope when bound on a request."""
    return _UNFILTERED_CUSTOM_SCOPE.get()


def set_unfiltered_custom_scope(scope: CustomNetworkReadScope | None):
    """Bind an unfiltered custom-network scope for the current request context."""
    return _UNFILTERED_CUSTOM_SCOPE.set(scope)


def reset_unfiltered_custom_scope(token: Any) -> None:
    """Restore the prior unfiltered custom-network scope."""
    _UNFILTERED_CUSTOM_SCOPE.reset(token)


def partition_network_ids(network_ids: Sequence[int] | None) -> tuple[tuple[int, ...], tuple[int, ...]]:
    """Split canonical network IDs into standard (<=1.5B) and custom (>1.5B) sorted tuples."""
    if not network_ids:
        return (), ()
    standard_ids = tuple(sorted({int(nid) for nid in network_ids if int(nid) <= STANDARD_NETWORK_ID_MAX}))
    custom_ids = tuple(sorted({int(nid) for nid in network_ids if int(nid) > STANDARD_NETWORK_ID_MAX}))
    return standard_ids, custom_ids


def _validate_client_id_header(raw: str | None) -> str | None:
    if raw is None:
        return None
    if (
        type(raw) is not str
        or not raw
        or len(raw) > 64
        or raw.strip() != raw
        or any(unicodedata.category(ch) == "Cc" for ch in raw)
    ):
        raise ValueError("custom_network_client_id_invalid")
    return raw


def _parse_pinned_versions_header(raw: str | None) -> tuple[tuple[int, int, str], ...] | None:
    if raw is None:
        return None
    if type(raw) is not str or not raw or len(raw) > 4096:
        raise ValueError("custom_network_versions_invalid")
    parsed_versions: list[tuple[int, int, str]] = []
    seen_ids: set[int] = set()
    for token in raw.split(","):
        parts = token.split(":")
        if len(parts) not in (2, 3):
            raise ValueError("custom_network_versions_invalid")
        raw_id, raw_ver = parts[0], parts[1]
        raw_mode = parts[2] if len(parts) == 3 else ""
        if (
            not raw_id.isascii()
            or not raw_id.isdecimal()
            or str(int(raw_id)) != raw_id
            or not raw_ver.isascii()
            or not raw_ver.isdecimal()
            or str(int(raw_ver)) != raw_ver
        ):
            raise ValueError("custom_network_versions_invalid")
        network_id = int(raw_id)
        version = int(raw_ver)
        if not CUSTOM_NETWORK_ID_MIN <= network_id <= CUSTOM_NETWORK_ID_MAX:
            raise ValueError("custom_network_versions_invalid")
        if network_id in seen_ids:
            raise ValueError("custom_network_versions_invalid")
        seen_ids.add(network_id)
        if raw_mode and raw_mode not in VALID_ADDRESS_MODES:
            raise ValueError("custom_network_versions_invalid")
        parsed_versions.append((network_id, version, raw_mode))
    if not parsed_versions or len(parsed_versions) > 100:
        raise ValueError("custom_network_versions_invalid")
    return tuple(sorted(parsed_versions, key=lambda entry: entry[0]))


def _parse_client_revision_header(raw: str | None) -> int | None:
    if raw is None:
        return None
    if type(raw) is not str or not raw.isascii() or not raw.isdecimal() or str(int(raw)) != raw:
        raise ValueError("custom_network_revision_invalid")
    rev = int(raw)
    if rev < 0 or rev > 9_223_372_036_854_775_807:
        raise ValueError("custom_network_revision_invalid")
    return rev


def extract_custom_network_headers(
    request: Any,
) -> tuple[str | None, tuple[tuple[int, int, str], ...] | None, int | None]:
    """Extract and validate trusted custom-network routing headers from an authenticated request."""
    headers = getattr(request, "headers", None)
    if headers is None:
        return None, None, None
    for header_name in (CUSTOM_CLIENT_ID_HEADER, CUSTOM_VERSIONS_HEADER, CUSTOM_REVISION_HEADER):
        getall = getattr(headers, "getall", None)
        if callable(getall):
            header_values = getall(header_name, [])
            if len(header_values) > 1:
                raise ValueError("duplicate_custom_network_header")
    client_id = _validate_client_id_header(headers.get(CUSTOM_CLIENT_ID_HEADER))
    pinned_versions = _parse_pinned_versions_header(headers.get(CUSTOM_VERSIONS_HEADER))
    client_revision = _parse_client_revision_header(headers.get(CUSTOM_REVISION_HEADER))
    if (pinned_versions is not None or client_revision is not None) and client_id is None:
        raise ValueError("custom_network_client_id_required")
    return client_id, pinned_versions, client_revision


def _manifest_base_relation(manifest: Any) -> tuple[str, str, str | None, str | None]:
    if manifest is None:
        base_schema = os.getenv("HLTHPRT_DB_SCHEMA") or os.getenv("DB_SCHEMA") or "mrf"
        return base_schema, "entity_address_unified", None, None
    layout = getattr(manifest, "compact_layout", None)
    if layout is not None:
        base_schema = layout.base.schema_name
        base_table = layout.base.table_name
        custom_schema = layout.custom.schema_name if layout.custom is not None else None
        custom_table = layout.custom.table_name if layout.custom is not None else None
        return base_schema, base_table, custom_schema, custom_table
    return manifest.schema_name, "entity_address_unified", None, None


async def _is_custom_networks_readable(driver: Any) -> bool:
    probe_sql = (
        "SELECT to_regclass('custom_networks.custom_network') IS NOT NULL "
        "AND COALESCE(has_table_privilege(to_regclass('custom_networks.custom_network'), 'SELECT'), false)"
    )
    try:
        if callable(getattr(driver, "fetchval", None)) and callable(getattr(driver, "fetch", None)):
            return (await driver.fetchval(probe_sql)) is True
        if callable(getattr(driver, "execute", None)):
            scalar_flag = (await driver.execute(text(probe_sql))).scalar()
            return scalar_flag is True
        return False
    except Exception:
        logger.debug("Custom network schema readability probe failed.", exc_info=True)
        return False


_PG_TYPED_PARAM_RE = re.compile(
    r"\$([0-9]+)::((?:double precision|character varying|timestamp with(?:out)? time zone|[a-zA-Z_][a-zA-Z0-9_]*)(?:\[\])?)"
)
_PG_PLAIN_PARAM_RE = re.compile(r"\$([0-9]+)\b")


def _to_sa_named_sql(pg_sql: str, args: Sequence[Any]) -> tuple[str, dict[str, Any]]:
    """Rewrite PostgreSQL $N and $N::type binds into SQLAlchemy-safe :_pN and CAST(:_pN AS type)."""
    named_sql = _PG_TYPED_PARAM_RE.sub(r"CAST(:_p\1 AS \2)", pg_sql)
    named_sql = _PG_PLAIN_PARAM_RE.sub(r":_p\1", named_sql)
    params = {f"_p{index}": arg_val for index, arg_val in enumerate(args, start=1)}
    return named_sql, params


async def _fetch_all_rows(driver: Any, pg_sql: str, *args: Any) -> list[Mapping[str, Any]]:
    """Run a parameterized query against either an asyncpg driver or SQLAlchemy AsyncSession."""
    if callable(getattr(driver, "fetch", None)):
        return list(await driver.fetch(pg_sql, *args))
    named_sql, params = _to_sa_named_sql(pg_sql, args)
    query_result = await driver.execute(text(named_sql), params)
    return list(query_result.mappings().all())


async def _fetch_one_val(driver: Any, pg_sql: str, *args: Any) -> Any:
    if callable(getattr(driver, "fetchval", None)):
        return await driver.fetchval(pg_sql, *args)
    named_sql, params = _to_sa_named_sql(pg_sql, args)
    query_result = await driver.execute(text(named_sql), params)
    return query_result.scalar()


def _to_pinned_network(network_row: Mapping[str, Any]) -> PinnedCustomNetwork:
    return PinnedCustomNetwork(
        network_id=int(network_row["network_id"]),
        version=int(network_row["active_version"]),
        address_mode=str(network_row["address_mode"]),
        member_count=int(network_row["member_count"]),
        location_count=int(network_row["location_count"]),
        display_name=str(network_row["display_name"]),
    )


async def _load_selected_custom_networks(
    driver: Any,
    custom_ids: tuple[int, ...],
    client_id: str,
    pinned_versions: tuple[tuple[int, int, str], ...] | None,
) -> tuple[PinnedCustomNetwork, ...]:
    network_rows = await _fetch_all_rows(
        driver,
        """
        SELECT cn.network_id,
               cn.owner_client_id,
               cn.display_name,
               cn.address_mode,
               COALESCE(cn.active_version, 0) AS active_version,
               cn.archived,
               COALESCE(cv.member_count, 0) AS member_count,
               COALESCE(cv.location_count, 0) AS location_count
          FROM custom_networks.custom_network AS cn
          LEFT JOIN custom_networks.custom_network_version AS cv
            ON cv.network_id = cn.network_id
           AND cv.version = cn.active_version
         WHERE cn.network_id = ANY($1::integer[])
           AND cn.owner_client_id = $2
           AND NOT cn.archived
         ORDER BY cn.network_id ASC
        """,
        list(custom_ids),
        client_id,
    )
    if len(network_rows) != len(custom_ids):
        raise NotFound("Custom network was not found.")
    by_id = {int(net_row["network_id"]): net_row for net_row in network_rows}
    if pinned_versions is not None:
        pinned_by_id = {nid: (ver, mode) for nid, ver, mode in pinned_versions}
        if set(pinned_by_id) != set(custom_ids):
            raise InvalidUsage("Custom network version header does not match selected custom networks.")
        for nid, (expected_ver, expected_mode) in pinned_by_id.items():
            net_row = by_id[nid]
            if int(net_row["active_version"]) != expected_ver or (
                expected_mode and str(net_row["address_mode"]) != expected_mode
            ):
                raise SanicException("Custom network version changed; restart request.", status_code=409)
    return tuple(_to_pinned_network(by_id[nid]) for nid in custom_ids)


async def _load_unfiltered_custom_networks(
    driver: Any,
    client_id: str,
    excluded_network_ids: Sequence[int] = (),
) -> tuple[PinnedCustomNetwork, ...]:
    network_rows = await _fetch_all_rows(
        driver,
        """
        SELECT cn.network_id,
               cn.display_name,
               cn.address_mode,
               cn.active_version,
               COALESCE(cv.member_count, 0) AS member_count,
               COALESCE(cv.location_count, 0) AS location_count
          FROM custom_networks.custom_network AS cn
          LEFT JOIN custom_networks.custom_network_version AS cv
            ON cv.network_id = cn.network_id
           AND cv.version = cn.active_version
         WHERE cn.owner_client_id = $1
           AND NOT cn.archived
           AND cn.active_version IS NOT NULL
         ORDER BY cn.network_id ASC
        """,
        client_id,
    )
    excluded_custom_ids = {int(nid) for nid in excluded_network_ids if int(nid) > STANDARD_NETWORK_ID_MAX}
    return tuple(
        _to_pinned_network(net_row) for net_row in network_rows if int(net_row["network_id"]) not in excluded_custom_ids
    )


async def _resolve_custom_index_flags(
    driver: Any,
    base_schema: str,
    base_table: str,
    *,
    has_selected: bool,
) -> tuple[bool, bool, bool, bool, bool]:
    if not (has_selected and callable(getattr(driver, "fetchrow", None))):
        return True, False, False, False, False
    from api.network_provider_only_scope import _resolve_po_base_index_capabilities

    has_bbox, has_npi_score, has_npi = await _resolve_po_base_index_capabilities(driver, base_schema, base_table)
    col_sql = (
        "SELECT EXISTS (SELECT 1 FROM information_schema.columns "
        "WHERE table_schema = $1 AND table_name = $2 AND column_name = $3)"
    )
    try:
        has_inferred_npi = bool(await driver.fetchval(col_sql, base_schema, base_table, "inferred_npi"))
    except Exception:
        logger.debug("Falling back to inferred_npi enabled after column probe error.", exc_info=True)
        has_inferred_npi = True
    try:
        has_telehealth_only = bool(await driver.fetchval(col_sql, base_schema, base_table, "is_telehealth_only"))
    except Exception:
        logger.debug("Falling back to is_telehealth_only disabled after column probe error.", exc_info=True)
        has_telehealth_only = False
    return has_inferred_npi, has_bbox, has_npi_score, has_npi, has_telehealth_only


async def resolve_custom_network_read_scope(
    driver: Any,
    manifest: Any,
    *,
    client_id: str | None,
    requested_custom_ids: Sequence[int] = (),
    pinned_versions: tuple[tuple[int, int, str], ...] | None = None,
    client_revision: int | None = None,
    unfiltered: bool = False,
    excluded_network_ids: Sequence[int] = (),
) -> CustomNetworkReadScope | None:
    """Verify owner-scoped custom networks inside the Reader snapshot transaction."""
    custom_ids = tuple(sorted({int(nid) for nid in requested_custom_ids if int(nid) > STANDARD_NETWORK_ID_MAX}))
    if not custom_ids and not (unfiltered and client_id):
        return None
    if custom_ids and not client_id:
        raise Forbidden("Custom network reads require an authenticated client identity.")
    if not await _is_custom_networks_readable(driver):
        if custom_ids:
            raise ServiceUnavailable(
                "Custom network data is unavailable.", headers={"Cache-Control": "private, no-store"}
            )
        return None
    rev_val = await _fetch_one_val(
        driver,
        "SELECT revision FROM custom_networks.custom_network_client_state WHERE owner_client_id = $1",
        client_id,
    )
    actual_revision = int(rev_val or 0)
    if client_revision is not None and actual_revision < int(client_revision):
        raise SanicException("Custom network revision lag; retry request.", status_code=409)

    selected_networks: tuple[PinnedCustomNetwork, ...] = ()
    unfiltered_networks: tuple[PinnedCustomNetwork, ...] = ()
    if custom_ids:
        selected_networks = await _load_selected_custom_networks(driver, custom_ids, str(client_id), pinned_versions)
    elif unfiltered and client_id:
        unfiltered_networks = await _load_unfiltered_custom_networks(driver, str(client_id), excluded_network_ids)
        if not unfiltered_networks:
            return None

    base_schema, base_table, custom_schema, custom_table = _manifest_base_relation(manifest)
    has_inferred_npi, has_bbox, has_npi_score, has_npi, has_telehealth_only = await _resolve_custom_index_flags(
        driver, base_schema, base_table, has_selected=bool(selected_networks)
    )
    return CustomNetworkReadScope(
        client_id=str(client_id),
        client_revision=actual_revision,
        selected_networks=selected_networks,
        unfiltered_networks=unfiltered_networks,
        base_schema=base_schema,
        base_table=base_table,
        custom_schema=custom_schema,
        custom_table=custom_table,
        has_inferred_npi=has_inferred_npi,
        has_bbox_indexes=has_bbox,
        has_npi_score_index=has_npi_score,
        has_npi_index=has_npi,
        has_telehealth_only=has_telehealth_only,
    )


def custom_network_parameters(custom_scope: CustomNetworkReadScope | None) -> dict[str, list[int]]:
    """Return reserved typed array parameters for set-based custom-network SQL joins."""
    if custom_scope is None or not custom_scope.is_selected:
        return {}
    db_nets = custom_scope.db_plus_csv_networks
    loc_nets = custom_scope.csv_location_networks
    all_nets = custom_scope.active_selected
    return {
        "_cn_db_ids": [n.network_id for n in db_nets],
        "_cn_db_versions": [n.version for n in db_nets],
        "_cn_loc_ids": [n.network_id for n in loc_nets],
        "_cn_loc_versions": [n.version for n in loc_nets],
        "_cn_all_ids": [n.network_id for n in all_nets],
        "_cn_all_versions": [n.version for n in all_nets],
    }


def custom_db_member_probe_sql(*, npi_expr: str = "COALESCE(a.npi, a.inferred_npi)") -> str:
    """Return an O(log N) B-tree index EXISTS probe across all selected db_plus_csv custom networks."""
    return (
        "EXISTS ("
        "SELECT 1 FROM custom_networks.custom_network_member AS _cnm "
        "JOIN UNNEST(CAST(:_cn_db_ids AS integer[]), CAST(:_cn_db_versions AS integer[])) "
        "AS _cnsel(network_id, version) "
        "ON _cnm.network_id = _cnsel.network_id AND _cnm.version = _cnsel.version "
        f"WHERE _cnm.npi = {npi_expr}"
        ")"
    )


def custom_db_member_npis_sql() -> str:
    """Return distinct member NPIs across all selected db_plus_csv custom networks."""
    return (
        "SELECT DISTINCT _cnm.npi "
        "FROM custom_networks.custom_network_member AS _cnm "
        "JOIN UNNEST(CAST(:_cn_db_ids AS integer[]), CAST(:_cn_db_versions AS integer[])) "
        "AS _cnsel(network_id, version) "
        "ON _cnm.network_id = _cnsel.network_id AND _cnm.version = _cnsel.version"
    )


def custom_public_base_address_relation_sql(
    custom_scope: CustomNetworkReadScope,
    *,
    columns: Sequence[str] | None = None,
) -> str:
    """Return pinned public-only base address relation matching EntityAddressUnified columns."""
    from db.models import EntityAddressUnified

    requested_columns = (
        tuple(col.name for col in EntityAddressUnified.__table__.columns) if columns is None else tuple(columns)
    )
    physical_names = tuple(name for name in requested_columns if name != "canonical_network_ids")
    physical_cols = ",".join(
        compact_identifier(name) if name in _OPTIONAL_ADDRESS_COLUMN_NAMES else f"_cn_base.{compact_identifier(name)}"
        for name in physical_names
    )
    shadow_rel = custom_scope.custom_shadow_relation_sql
    shadow_guard = (
        f" AND NOT EXISTS (SELECT 1 FROM {shadow_rel} _cn_sh WHERE _cn_sh.location_key = _cn_base.location_key)"
        if shadow_rel is not None
        else ""
    )
    inner = (
        f"SELECT {physical_cols} FROM {custom_scope.base_relation_sql} _cn_base "
        "WHERE _cn_base.row_origin <> 'network_custom' "
        f"AND _cn_base.row_origin IN {_PUBLIC_ROW_ORIGINS_SQL}{shadow_guard}"
    )
    normalized = with_optional_address_columns(inner, requested_columns)
    if "canonical_network_ids" not in requested_columns:
        return f"({normalized})"
    projected = ",".join(
        "'{}'::integer[] AS \"canonical_network_ids\""
        if name == "canonical_network_ids"
        else f"_cn_pub.{compact_identifier(name)}"
        for name in requested_columns
    )
    return f"(SELECT {projected} FROM ({normalized}) _cn_pub)"


_CSV_LOCATION_COLUMN_SQL: dict[str, str] = {
    "entity_type": "'npi'::character varying",
    "entity_id": "lpad(_cnl.npi::text, 10, '0')::character varying",
    "npi": "_cnl.npi::bigint",
    "inferred_npi": "NULL::bigint",
    "location_key": "_cnl.location_key::character varying",
    "row_origin": "'custom_network'::character varying",
    "archive_identity_version": "'v2'::character varying",
    "address_precision": "'street'::character varying",
    "premise_key": "_cnl.premise_key::uuid",
    "zip5": "_cnl.zip5::character varying",
    "state_code": "_cnl.state_code::character varying",
    "city_norm": "LOWER(TRIM(COALESCE(_cnl.city_name, '')))::character varying",
    "source_mask": "0::bigint",
    "address_source_mask": "0::bigint",
    "source_count": "1::integer",
    "independent_source_count": "1::integer",
    "multi_source_confirmed": "FALSE::boolean",
    "distinct_payer_count": "0::integer",
    "distinct_fhir_payer_count": "0::integer",
    "distinct_mrf_only_payer_count": "0::integer",
    "fhir_payer_credit": "0::numeric(6,2)",
    "mrf_only_payer_credit": "0::numeric(6,2)",
    "is_hospital_facility": "FALSE::boolean",
    "location_confidence_id": "0::smallint",
    "confidence_score": "_cnl.address_score::smallint",
    "address_sources": "ARRAY['custom_network']::character varying[]",
    "source_record_ids": "ARRAY[]::character varying[]",
    "aca_plan_array": "ARRAY[]::character varying[]",
    "aca_network_array": "ARRAY[]::character varying[]",
    "ptg_plan_array": "ARRAY[]::character varying[]",
    "ptg_source_array": "ARRAY[]::character varying[]",
    "group_plan_array": "ARRAY[]::character varying[]",
    "checksum": "0::bigint",
    "type": "'practice'::character varying",
    "taxonomy_array": "COALESCE(_cnl.taxonomy_array, _cnl.primary_taxonomy_array, ARRAY[0]::integer[])",
    "canonical_network_ids": "ARRAY[_cnl.network_id]::integer[]",
    "plans_network_array": "ARRAY[]::integer[]",
    "procedures_array": "ARRAY[]::integer[]",
    "medications_array": "ARRAY[]::integer[]",
    "first_line": "_cnl.first_line::character varying",
    "second_line": "_cnl.second_line::character varying",
    "city_name": "_cnl.city_name::character varying",
    "state_name": "_cnl.state_code::character varying",
    "postal_code": (
        "CASE WHEN _cnl.zip4 IS NOT NULL AND _cnl.zip4 <> '' "
        "THEN (_cnl.zip5 || '-' || _cnl.zip4)::character varying "
        "ELSE _cnl.zip5::character varying END"
    ),
    "country_code": "'US'::character varying",
    "formatted_address": "_cnl.formatted_address::character varying",
    "lat": "_cnl.lat::numeric(11,8)",
    "long": "_cnl.long::numeric(11,8)",
    "address_key": "_cnl.address_key::uuid",
    "payer_positive_logits": "NULL::jsonb",
    "address_score": "_cnl.address_score::smallint",
    "zip4": "_cnl.zip4::character varying",
    "zip5_valid": "_cnl.zip5_valid::boolean",
    "entity_type_code": "_cnl.entity_type_code::smallint",
    "primary_taxonomy_array": "_cnl.primary_taxonomy_array::integer[]",
    "npi_exists": "TRUE::boolean",
    "geog": "_cnl.geog",
    "location_id": "_cnl.location_id::uuid",
    "geocode_source": "_cnl.geo_source::character varying",
    "geocode_quality": "'custom_csv'::character varying",
}


def _typed_null_sql_for_sa_column(sa_col: Any) -> str:
    """Return a PostgreSQL-compatible typed NULL expression matching an EntityAddressUnified column."""
    from sqlalchemy import DATE, SMALLINT, BigInteger, Boolean, DateTime, Float, Integer, Numeric
    from sqlalchemy.dialects.postgresql import ARRAY as PG_ARRAY
    from sqlalchemy.dialects.postgresql import UUID as PG_UUID

    col_type = sa_col.type
    if isinstance(col_type, PG_ARRAY):
        if isinstance(col_type.item_type, Integer):
            return "ARRAY[]::integer[]"
        return "ARRAY[]::character varying[]"
    if isinstance(col_type, PG_UUID):
        return "NULL::uuid"
    if isinstance(col_type, Boolean):
        return "NULL::boolean"
    if isinstance(col_type, BigInteger):
        return "NULL::bigint"
    if isinstance(col_type, SMALLINT):
        return "NULL::smallint"
    if isinstance(col_type, Integer):
        return "NULL::integer"
    if isinstance(col_type, Float):
        return "NULL::double precision"
    if isinstance(col_type, Numeric):
        precision = getattr(col_type, "precision", None)
        scale = getattr(col_type, "scale", None)
        if precision is not None and scale is not None:
            return f"NULL::numeric({precision},{scale})"
        return "NULL::numeric"
    if isinstance(col_type, DATE):
        return "NULL::date"
    if isinstance(col_type, DateTime):
        return "NULL::timestamp without time zone"
    return "NULL::character varying"


def custom_csv_projected_relation_sql(*, columns: Sequence[str] | None = None, include_geog: bool = False) -> str:
    """Return an EntityAddressUnified-compatible subquery over selected custom_network_location rows."""
    from db.models import EntityAddressUnified

    table_cols = {col.name: col for col in EntityAddressUnified.__table__.columns}
    requested = tuple(col.name for col in EntityAddressUnified.__table__.columns) if columns is None else tuple(columns)
    if include_geog and "geog" not in requested:
        requested = (*requested, "geog")

    projections: list[str] = []
    for name in requested:
        expr = _CSV_LOCATION_COLUMN_SQL.get(name)
        if expr is None:
            sa_col = table_cols.get(name)
            expr = _typed_null_sql_for_sa_column(sa_col) if sa_col is not None else "NULL::character varying"
        projections.append(f"{expr} AS {compact_identifier(name)}")

    select_prefix = "SELECT " if include_geog else "SELECT DISTINCT ON (_cnl.npi, _cnl.address_key) "
    order_suffix = (
        ""
        if include_geog
        else " ORDER BY _cnl.npi ASC, _cnl.address_key ASC, _cnl.address_score DESC, _cnl.network_id ASC"
    )
    return (
        "(" + select_prefix + ", ".join(projections) + " FROM custom_networks.custom_network_location AS _cnl "
        "JOIN UNNEST(CAST(:_cn_loc_ids AS integer[]), CAST(:_cn_loc_versions AS integer[])) "
        "AS _cnlsel(network_id, version) "
        "ON _cnl.network_id = _cnlsel.network_id AND _cnl.version = _cnlsel.version" + order_suffix + ")"
    )


def custom_list_address_relation_sql(
    scope: Any,
    office_relation_sql: str | None,
    *,
    has_inferred_npi: bool = True,
) -> str:
    """Build one set-based UNION ALL address relation for list_providers combining standard and custom branches."""
    from db.models import EntityAddressUnified

    custom_scope: CustomNetworkReadScope = scope.custom_scope
    cols = tuple(col.name for col in EntityAddressUnified.__table__.columns)
    col_list = ", ".join(compact_identifier(col_name) for col_name in cols)
    branches: list[str] = []
    if office_relation_sql and getattr(scope, "standard_network_ids", None):
        branches.append(f"SELECT {col_list} FROM {office_relation_sql} AS _std_lst")
    if custom_scope.db_plus_csv_networks:
        pub_rel = custom_public_base_address_relation_sql(custom_scope, columns=cols)
        npi_expr = "COALESCE(_cdb.npi, _cdb.inferred_npi)" if has_inferred_npi else "_cdb.npi"
        branches.append(
            f"SELECT {col_list} FROM {pub_rel} AS _cdb WHERE {custom_db_member_probe_sql(npi_expr=npi_expr)}"
        )
    if custom_scope.csv_location_networks:
        csv_rel = custom_csv_projected_relation_sql(columns=cols)
        branches.append(f"SELECT {col_list} FROM {csv_rel} AS _ccsv")
    if not branches:
        pub_rel = custom_public_base_address_relation_sql(custom_scope, columns=cols)
        return f"(SELECT {col_list} FROM {pub_rel} AS _cn_empty WHERE FALSE)"
    if len(branches) == 1:
        return f"({branches[0]})"
    return "(" + " UNION ALL ".join(branches) + ")"


def _select_custom_evidence_prefilter(
    custom_scope: CustomNetworkReadScope,
    context: CustomGeoBranchContext,
    npi_expr: str,
) -> Any:
    from api.network_provider_only_npi import _po_evidence_npi_filter_sql
    from api.provider_geo_sql import PoEvidencePrefilter

    npi_filter_sql = _po_evidence_npi_filter_sql(context.base_extra_filters)
    has_primary_tax = bool(context.use_taxonomy_filter) and bool(context.primary_only)
    max_evidence = (
        _CUSTOM_EVIDENCE_PREFILTER_FILTERED_MAX_ROWS
        if (has_primary_tax or bool(npi_filter_sql))
        else _CUSTOM_EVIDENCE_PREFILTER_MAX_ROWS
    )
    if custom_scope.total_db_members > max_evidence:
        return None
    has_score_filter = context.score_explicit or "global_logit" in context.unified_cols
    if (
        custom_scope.has_npi_score_index
        and has_score_filter
        and context.min_score >= 45
        and custom_scope.has_inferred_npi
    ):
        lookup_pred = (
            f"{npi_expr} = _pk.npi\n"
            "             AND a.type IN ('primary', 'secondary', 'practice', 'site')\n"
            "             AND (a.confidence_score IS NULL OR a.confidence_score >= 45)"
        )
    elif custom_scope.has_npi_index:
        lookup_pred = "a.npi = _pk.npi"
    else:
        return None
    return PoEvidencePrefilter(
        evidence_npis_sql=custom_db_member_npis_sql(),
        npi_lookup_predicate_sql=lookup_pred,
        npi_filter_sql=npi_filter_sql,
    )


def _select_custom_bbox_prefilter(
    custom_scope: CustomNetworkReadScope,
    context: CustomGeoBranchContext,
) -> Any:
    from api.network_provider_only_npi import _finite_geo_coordinates
    from api.provider_geo_sql import PoBboxPrefilter
    from api.ptg2_address_assurance_sql import geo_envelope_bounds

    if not custom_scope.has_bbox_indexes:
        return None
    coords = _finite_geo_coordinates(context.in_lat, context.in_long, context.radius)
    if coords is None or not (0.0 < coords[2] <= _CUSTOM_BBOX_MAX_RADIUS_MILES):
        return None
    bounds = geo_envelope_bounds(*coords)
    if not (bounds["geo_min_long"] > -180.0 and bounds["geo_max_long"] < 180.0):
        return None
    conf_pred = None
    if context.min_score > 0:
        if context.score_explicit:
            conf_pred = f"b.confidence_score >= {context.min_score}"
        elif "global_logit" in context.unified_cols:
            conf_pred = f"(b.confidence_score IS NULL OR b.confidence_score >= {context.min_score})"
    return PoBboxPrefilter(
        physical_base_sql=custom_scope.base_relation_sql,
        evidence_probe_sql=custom_db_member_probe_sql(npi_expr="b.npi"),
        confidence_predicate_sql=conf_pred,
    )


def _attach_custom_db_prefilter(
    db_query: Any,
    custom_scope: CustomNetworkReadScope,
    context: CustomGeoBranchContext,
    npi_expr: str,
    member_probe: str,
) -> Any:
    from api.network_provider_only_npi import _has_exact_npi_filter

    if db_query.search_table_sql or _has_exact_npi_filter(context.base_extra_filters):
        return db_query
    evidence_prefilter = _select_custom_evidence_prefilter(custom_scope, context, npi_expr)
    if evidence_prefilter is not None:
        stripped_extra = db_query.extra_clause.replace(f"\n          AND {member_probe}", "", 1)
        return replace(db_query, extra_clause=stripped_extra, po_evidence_prefilter=evidence_prefilter)
    bbox_prefilter = _select_custom_bbox_prefilter(custom_scope, context)
    if bbox_prefilter is not None:
        stripped_extra = db_query.extra_clause.replace(f"\n          AND {member_probe}", "", 1)
        return replace(db_query, extra_clause=stripped_extra, po_bbox_prefilter=bbox_prefilter)
    return db_query


def _custom_db_score_context(
    context: CustomGeoBranchContext,
    pub_rel: str,
    has_provider_proj: bool,
    score_ctx_cls: Any,
) -> Any:
    has_telehealth_only = (
        bool(context.provider_search is not None and getattr(context.provider_search, "has_telehealth_only", False))
        if has_provider_proj
        else ("is_telehealth_only" in context.unified_cols)
    )
    return score_ctx_cls(
        min_score=context.min_score,
        is_score_explicit=context.score_explicit,
        address_table_sql=pub_rel,
        is_unified_geo=True,
        has_network_projection=False,
        has_scoped_scores=False,
        active_network_scope=None,
        has_provider_projection=has_provider_proj,
        has_provider_scores=bool(context.provider_search is not None and context.provider_search.has_address_score),
        has_facility_ownership=bool(
            context.provider_search is not None and context.provider_search.has_facility_ownership
        ),
        has_telehealth_only=has_telehealth_only,
    )


async def _build_custom_db_geo_branch(
    custom_scope: CustomNetworkReadScope,
    context: CustomGeoBranchContext,
    hooks: CustomGeoBranchHooks,
) -> Any:
    from api.provider_geo_claims_sql import attach_claims_scope_to_nearby
    from api.provider_geo_search import prepare_nearby_projection_filters, usable_provider_geo_search_for_modality
    from api.provider_geo_sql import nearby_extra_clauses

    db_provider_search = usable_provider_geo_search_for_modality(context.provider_search, context.unified_cols)
    context = replace(context, provider_search=db_provider_search)
    pub_rel = custom_public_base_address_relation_sql(custom_scope)
    db_filters = list(context.base_extra_filters)
    npi_expr = custom_scope.effective_npi_expr("a")
    member_probe = custom_db_member_probe_sql(npi_expr=npi_expr)
    db_filters.append(member_probe)
    _, db_has_provider_proj, db_source_shift = prepare_nearby_projection_filters(
        db_filters,
        pub_rel,
        context.provider_search,
        {
            "minimum": context.minimum,
            "min_score": context.min_score,
            "pre_extra_clause": nearby_extra_clauses(db_filters, None, context.base_plan_pos)[0],
            "ilike_clause": context.ilike_clause,
            "is_unified_geo": True,
            "claims_scope": context.claims_scope,
        },
        {"scoped_relation": lambda *_args: None, "has_network_source_count": lambda: False},
    )
    score_ctx = _custom_db_score_context(context, pub_rel, db_has_provider_proj, hooks.score_ctx_cls)
    await hooks.append_scores(db_filters, score_ctx, context.unified_cols)
    db_extra_clause, _ = nearby_extra_clauses(db_filters, None, context.base_plan_pos + db_source_shift)
    db_query = attach_claims_scope_to_nearby(
        hooks.build_nearby_query(
            context.taxonomy_conditions,
            db_extra_clause,
            context.ilike_clause,
            use_taxonomy_filter=context.use_taxonomy_filter,
            primary_only=context.primary_only,
            address_table_sql=pub_rel,
            geo_precision_clause=hooks.exact_geo_precision(pub_rel),
            provider_search=context.provider_search,
        ),
        context.provider_search,
        context.claims_scope,
    )
    db_query = _attach_custom_db_prefilter(db_query, custom_scope, context, npi_expr, member_probe)
    return replace(
        db_query,
        geo_type_clause="AND a.type IN ('primary', 'secondary', 'practice', 'site')",
        use_resolved_taxonomy_arrays=context.use_resolved_taxonomy_arrays,
        name_has_trigram=context.name_has_trigram,
        include_total=False,
    )


def _build_custom_csv_geo_branch(
    context: CustomGeoBranchContext,
    hooks: CustomGeoBranchHooks,
) -> Any:
    from api.provider_geo_sql import nearby_extra_clauses

    csv_rel = custom_csv_projected_relation_sql(include_geog=True)
    csv_filters = list(context.base_extra_filters)
    if context.minimum and context.minimum > 1:
        csv_filters.append("1=0")
    if context.min_score > 0:
        csv_filters.append(f"a.confidence_score >= {int(context.min_score)}")
    csv_extra_clause, _ = nearby_extra_clauses(csv_filters, None, context.base_plan_pos)
    csv_precision = "\n                          AND a.lat IS NOT NULL AND a.long IS NOT NULL"
    csv_query = hooks.build_nearby_query(
        context.taxonomy_conditions,
        csv_extra_clause,
        context.ilike_clause,
        use_taxonomy_filter=context.use_taxonomy_filter,
        primary_only=context.primary_only,
        address_table_sql=csv_rel,
        geo_precision_clause=csv_precision,
        provider_search=None,
    )
    return replace(
        csv_query,
        geo_type_clause="AND a.type IN ('primary', 'secondary', 'practice', 'site')",
        search_table_sql=None,
        search_provider_facts=False,
        search_has_entity_type_code=False,
        search_has_address_score=False,
        search_has_network_scores=False,
        search_has_zip5_valid=False,
        search_has_primary_taxonomy_array=False,
        search_has_npi_exists=False,
        search_has_office_key=False,
        address_has_entity_type=True,
        address_has_inferred_npi=False,
        address_has_confidence_score=True,
        address_has_geog=True,
        use_resolved_taxonomy_arrays=context.use_resolved_taxonomy_arrays,
        name_has_trigram=context.name_has_trigram,
        include_total=False,
    )


async def build_custom_geo_branches(
    scope: Any,
    context: CustomGeoBranchContext,
    hooks: CustomGeoBranchHooks,
) -> tuple[Any, ...]:
    """Build adaptive set-based NearbySqlQuery branches for custom DB offices and custom CSV locations."""
    custom_scope: CustomNetworkReadScope | None = getattr(scope, "custom_scope", None)
    if custom_scope is None or not custom_scope.is_selected:
        return ()
    branches: list[Any] = []
    if custom_scope.db_plus_csv_networks:
        branches.append(await _build_custom_db_geo_branch(custom_scope, context, hooks))
    if custom_scope.csv_location_networks:
        branches.append(_build_custom_csv_geo_branch(context, hooks))
    return tuple(branches)


def _format_custom_location_row(location_row: Mapping[str, Any]) -> dict[str, Any]:
    """Convert one custom_network_location DB row into a public-compatible address candidate dict."""
    npi = int(location_row["npi"])
    address_key = str(location_row["address_key"])
    premise_key = str(location_row["premise_key"]) if location_row.get("premise_key") is not None else None
    location_key = str(location_row["location_key"])
    zip5 = location_row.get("zip5") or ""
    zip4 = location_row.get("zip4") or ""
    postal_code = f"{zip5}-{zip4}" if zip5 and zip4 else (zip5 or None)
    score = int(location_row.get("address_score") or CUSTOM_NETWORK_ADDRESS_SCORE)
    return {
        "npi": npi,
        "address_key": address_key,
        "premise_key": premise_key,
        "address_site_key": premise_key or address_key,
        "location_key": location_key,
        "location_id": str(location_row["location_id"]),
        "type": "practice",
        "entity_type": "npi",
        "entity_id": f"{npi:010d}",
        "first_line": location_row.get("first_line"),
        "second_line": location_row.get("second_line"),
        "city_name": location_row.get("city_name"),
        "state_name": location_row.get("state_code"),
        "state_code": location_row.get("state_code"),
        "postal_code": postal_code,
        "zip5": zip5 or None,
        "zip4": zip4 or None,
        "country_code": "US",
        "telephone_number": None,
        "fax_number": None,
        "formatted_address": location_row.get("formatted_address"),
        "lat": float(location_row["lat"]) if location_row.get("lat") is not None else None,
        "long": float(location_row["long"]) if location_row.get("long") is not None else None,
        "confidence_score": score,
        "address_score": score,
        "source_count": 1,
        "address_precision": "street",
        "row_origin": "custom_network",
        "geocode_source": location_row.get("geo_source"),
        "geocode_quality": "custom_csv",
        "_custom_network_location": True,
        "_custom_network_origin": str(location_row.get("origin") or "csv_geocoded"),
        "_base_row_identities": [f"location:{location_key}"],
    }


async def fetch_custom_member_npis(
    session: Any,
    custom_scope: CustomNetworkReadScope | None,
    npis: Sequence[int],
    *,
    db_only: bool = False,
    unfiltered: bool = False,
) -> set[int]:
    """Return subset of requested NPIs that are members of active custom networks in scope."""
    if custom_scope is None or not npis:
        return set()
    nets = custom_scope.unfiltered_networks if unfiltered else custom_scope.active_selected
    if db_only:
        nets = tuple(n for n in nets if n.address_mode == "db_plus_csv")
    if not nets:
        return set()
    member_rows = await _fetch_all_rows(
        session,
        """
        SELECT DISTINCT m.npi
          FROM custom_networks.custom_network_member AS m
          JOIN UNNEST($1::integer[], $2::integer[]) AS sel(network_id, version)
            ON m.network_id = sel.network_id AND m.version = sel.version
         WHERE m.npi = ANY($3::bigint[])
        """,
        [n.network_id for n in nets],
        [n.version for n in nets],
        sorted({int(raw_npi) for raw_npi in npis}),
    )
    return {int(member_row["npi"]) for member_row in member_rows}


def _build_custom_location_query(
    nets: Sequence[PinnedCustomNetwork],
    npis: Sequence[int],
    location_filter: CustomLocationFilter,
) -> tuple[list[str], list[Any]]:
    clauses = ["l.npi = ANY($3::bigint[])"]
    params: list[Any] = [
        [n.network_id for n in nets],
        [n.version for n in nets],
        sorted({int(raw_npi) for raw_npi in npis}),
    ]
    if location_filter.unfiltered:
        clauses.append("l.origin = 'csv_geocoded'")
    if location_filter.address_key is not None:
        params.append(str(location_filter.address_key))
        clauses.append(f"l.address_key = ${len(params)}::uuid")
    if location_filter.address_site_key is not None:
        params.append(str(location_filter.address_site_key))
        clauses.append(f"COALESCE(l.premise_key, l.address_key) = ${len(params)}::uuid")
    if location_filter.location_keys:
        params.append(list(location_filter.location_keys))
        clauses.append(f"l.location_key = ANY(${len(params)}::text[])")
    if location_filter.min_address_score > 0:
        params.append(int(location_filter.min_address_score))
        clauses.append(f"l.address_score >= ${len(params)}::smallint")
    return clauses, params


async def fetch_custom_npi_locations_map(
    session: Any,
    custom_scope: CustomNetworkReadScope | None,
    npis: Sequence[int],
    *,
    location_filter: CustomLocationFilter | None = None,
) -> dict[int, list[dict[str, Any]]]:
    """Fetch custom_network_location rows for bounded NPIs in one indexed query."""
    effective_filter = location_filter or CustomLocationFilter()
    if custom_scope is None or not npis:
        return {}
    if effective_filter.min_address_sources and effective_filter.min_address_sources > 1:
        return {}
    nets = custom_scope.unfiltered_networks if effective_filter.unfiltered else custom_scope.csv_location_networks
    if not nets:
        return {}
    if effective_filter.min_address_score and effective_filter.min_address_score > CUSTOM_NETWORK_ADDRESS_SCORE:
        return {}
    clauses, params = _build_custom_location_query(nets, npis, effective_filter)
    location_rows = await _fetch_all_rows(
        session,
        f"""
        SELECT DISTINCT ON (l.npi, l.address_key)
               l.npi, l.address_key, l.premise_key, l.location_id, l.location_key,
               l.origin, l.first_line, l.second_line, l.city_name, l.state_code,
               l.zip5, l.zip4, l.formatted_address, l.lat, l.long,
               l.geo_source, l.address_score
          FROM custom_networks.custom_network_location AS l
          JOIN UNNEST($1::integer[], $2::integer[]) AS sel(network_id, version)
            ON l.network_id = sel.network_id AND l.version = sel.version
         WHERE {" AND ".join(clauses)}
         ORDER BY l.npi ASC, l.address_key ASC, l.address_score DESC, l.network_id ASC
        """,
        *params,
    )
    locations_by_npi: dict[int, list[dict[str, Any]]] = {}
    for location_row in location_rows:
        formatted_location = _format_custom_location_row(location_row)
        locations_by_npi.setdefault(formatted_location["npi"], []).append(formatted_location)
    return locations_by_npi


def _merge_provider_custom_locations(
    base_entries: Sequence[dict[str, Any]],
    custom_entries: Sequence[dict[str, Any]],
    *,
    apply_score_floor: bool,
) -> list[dict[str, Any]]:
    base_rows = [dict(base_entry) for base_entry in base_entries]
    custom_by_ak = {
        str(custom_entry["address_key"]): custom_entry
        for custom_entry in custom_entries
        if custom_entry.get("address_key")
    }
    seen_aks: set[str] = set()
    for base_row in base_rows:
        ak = str(base_row.get("address_key") or "")
        if not ak:
            continue
        seen_aks.add(ak)
        if apply_score_floor and ak in custom_by_ak:
            custom_score = int(custom_by_ak[ak].get("address_score") or CUSTOM_NETWORK_ADDRESS_SCORE)
            cur_score = base_row.get("confidence_score")
            if cur_score is None or int(cur_score) < custom_score:
                base_row["confidence_score"] = custom_score
                base_row["address_score"] = custom_score
    for custom_entry in custom_entries:
        ak = str(custom_entry.get("address_key") or "")
        if ak and ak not in seen_aks:
            seen_aks.add(ak)
            base_rows.append(dict(custom_entry))
    return base_rows


def merge_custom_locations_with_score_floor(
    base_by_npi: Mapping[int, Sequence[dict[str, Any]]],
    custom_by_npi: Mapping[int, Sequence[dict[str, Any]]],
    *,
    apply_score_floor: bool,
) -> dict[int, list[dict[str, Any]]]:
    """Merge base DB address rows with custom CSV locations, applying score floor 65 when selected."""
    return {
        provider_npi: _merge_provider_custom_locations(
            base_by_npi.get(provider_npi, ()),
            custom_by_npi.get(provider_npi, ()),
            apply_score_floor=apply_score_floor,
        )
        for provider_npi in sorted(set(base_by_npi) | set(custom_by_npi))
    }


async def _fetch_custom_member_versions(
    session: Any,
    db_nets: Sequence[PinnedCustomNetwork],
    unique_npis: list[int],
) -> dict[int, list[tuple[int, int]]]:
    if not db_nets:
        return {}
    member_rows = await _fetch_all_rows(
        session,
        """
        SELECT m.npi, m.network_id, m.version
          FROM custom_networks.custom_network_member AS m
          JOIN UNNEST($1::integer[], $2::integer[]) AS sel(network_id, version)
            ON m.network_id = sel.network_id AND m.version = sel.version
         WHERE m.npi = ANY($3::bigint[])
         ORDER BY m.npi ASC, m.network_id ASC
        """,
        [n.network_id for n in db_nets],
        [n.version for n in db_nets],
        unique_npis,
    )
    members_by_npi: dict[int, list[tuple[int, int]]] = {}
    for member_row in member_rows:
        members_by_npi.setdefault(int(member_row["npi"]), []).append(
            (int(member_row["network_id"]), int(member_row["version"]))
        )
    return members_by_npi


def _build_office_membership_entries(
    provider_npi: int,
    address_key: str,
    per_network: Mapping[int, tuple[int, str]],
    *,
    include_evidence: bool,
) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    for nid in sorted(per_network):
        ver, loc_id = per_network[nid]
        entry: dict[str, Any] = {
            "network_id": nid,
            "provider_system": "npi",
            "provider_id": f"{provider_npi:010d}",
            "location_id": loc_id,
        }
        if include_evidence:
            entry["evidence_ids"] = [f"custom_network:{nid}:v{ver}:{provider_npi:010d}:{address_key}"]
        entries.append(entry)
    return entries


async def _fetch_custom_location_office_map(
    session: Any,
    nets: Sequence[PinnedCustomNetwork],
    unique_npis: list[int],
    office_keys: Mapping[tuple[int, str], Any],
) -> dict[tuple[int, str], list[tuple[int, int, str, str]]]:
    loc_rows = await _fetch_all_rows(
        session,
        """
        SELECT l.npi, l.address_key, l.network_id, l.version, l.location_id, l.origin
          FROM custom_networks.custom_network_location AS l
          JOIN UNNEST($1::integer[], $2::integer[]) AS sel(network_id, version)
            ON l.network_id = sel.network_id AND l.version = sel.version
         WHERE l.npi = ANY($3::bigint[])
         ORDER BY l.npi ASC, l.address_key ASC, l.network_id ASC
        """,
        [n.network_id for n in nets],
        [n.version for n in nets],
        unique_npis,
    )
    loc_by_office: dict[tuple[int, str], list[tuple[int, int, str, str]]] = {}
    for loc_row in loc_rows:
        office_key = (int(loc_row["npi"]), str(loc_row["address_key"]))
        if office_key in office_keys:
            origin = str(loc_row.get("origin") or "csv_asserted_db")
            loc_by_office.setdefault(office_key, []).append(
                (int(loc_row["network_id"]), int(loc_row["version"]), str(loc_row["location_id"]), origin)
            )
    return loc_by_office


async def fetch_custom_npi_memberships_map(
    session: Any,
    custom_scope: CustomNetworkReadScope | None,
    office_keys: Mapping[tuple[int, str], Any],
    *,
    include_evidence: bool = False,
    unfiltered: bool = False,
) -> dict[tuple[int, str], list[dict[str, Any]]]:
    """Return custom-network membership facts for a bounded page of (npi, address_key) offices."""
    if custom_scope is None or not office_keys:
        return {}
    nets = custom_scope.unfiltered_networks if unfiltered else custom_scope.active_selected
    if not nets:
        return {}
    unique_npis = sorted({int(npi) for npi, _ in office_keys})
    db_nets = tuple(n for n in nets if n.address_mode == "db_plus_csv")
    members_by_npi = await _fetch_custom_member_versions(session, db_nets, unique_npis)
    loc_by_office = await _fetch_custom_location_office_map(session, nets, unique_npis, office_keys)
    db_candidates = [(provider_npi, ak) for provider_npi, ak in sorted(office_keys) if provider_npi in members_by_npi]
    public_base_offices = (
        await fetch_public_base_office_keys(session, custom_scope, db_candidates) if db_candidates else set()
    )
    facts_by_office: dict[tuple[int, str], list[dict[str, Any]]] = {}
    for provider_npi, ak in sorted(office_keys):
        office_locs = loc_by_office.get((provider_npi, ak), ())
        per_network: dict[int, tuple[int, str]] = (
            {nid: (ver, ak) for nid, ver in members_by_npi.get(provider_npi, ())}
            if (provider_npi, ak) in public_base_offices
            else {}
        )
        for nid, ver, loc_id, _origin in office_locs:
            per_network[nid] = (ver, loc_id)
        if per_network:
            facts_by_office[(provider_npi, ak)] = _build_office_membership_entries(
                provider_npi, ak, per_network, include_evidence=include_evidence
            )
    return facts_by_office


def merge_membership_maps(
    base_memberships: Mapping[tuple[int, str], list[dict[str, Any]]],
    custom_memberships: Mapping[tuple[int, str], list[dict[str, Any]]],
) -> dict[tuple[int, str], list[dict[str, Any]]]:
    """Merge standard and custom office network_memberships without duplicates."""
    merged: dict[tuple[int, str], list[dict[str, Any]]] = {}
    for office_key in sorted(set(base_memberships) | set(custom_memberships)):
        seen: dict[tuple[int, str, str, str], dict[str, Any]] = {}
        for entry in list(base_memberships.get(office_key, ())) + list(custom_memberships.get(office_key, ())):
            dedupe_key = (
                int(entry["network_id"]),
                str(entry["provider_system"]),
                str(entry["provider_id"]),
                str(entry["location_id"]),
            )
            if dedupe_key not in seen:
                seen[dedupe_key] = dict(entry)
            elif "evidence_ids" in entry:
                existing_evidence_ids = set(seen[dedupe_key].get("evidence_ids") or ())
                existing_evidence_ids.update(entry["evidence_ids"])
                seen[dedupe_key]["evidence_ids"] = sorted(existing_evidence_ids)
        merged[office_key] = [seen[k] for k in sorted(seen)]
    return merged


def custom_batch_cache_headers(request: Any, plan_scope: Any) -> dict[str, str] | None:
    """Return private no-store cache headers when a batch request is tenant- or plan-scoped."""
    has_custom_header = (getattr(request, "headers", None) or {}).get(CUSTOM_CLIENT_ID_HEADER) is not None
    if plan_scope is not None or has_custom_header or current_unfiltered_custom_scope() is not None:
        return {"Cache-Control": "private, no-store"}
    return None


async def resolve_scoped_batch_member_npis(
    session: Any,
    scope: Any,
    npis: Sequence[int],
    details_by_npi: Mapping[int, Any],
) -> set[int]:
    """Return requested NPIs authorized as provider-only or custom-network members with an identity record."""
    has_po = bool(getattr(scope, "has_provider_only", False))
    has_custom = bool(getattr(scope, "has_custom_networks", False))
    if not (has_po or has_custom):
        return set()
    po_session = session
    if po_session is None:
        from db.connection import current_session

        try:
            po_session = current_session()
        except RuntimeError:
            return set()
    authorized_npis: set[int] = set()
    if has_po:
        from api.network_provider_only_scope import resolve_point_provider_only_npis

        po_npis = await resolve_point_provider_only_npis(po_session, scope.provider_only, npis)
        authorized_npis.update(identity for identity in po_npis if details_by_npi.get(identity) is not None)
    if has_custom:
        cn_npis = await fetch_custom_member_npis(po_session, scope.custom_scope, npis)
        authorized_npis.update(identity for identity in cn_npis if details_by_npi.get(identity) is not None)
    return authorized_npis


from api.custom_network_catalog_read import (
    CustomProvidersQuery,
    fetch_custom_catalog_items,
    fetch_custom_network_stats_items,
    fetch_public_base_office_keys,
    format_custom_fhir_catalog_items,
    matched_custom_network_ids_for_npi,
    read_custom_network_providers,
)

__all__ = [
    "CUSTOM_CLIENT_ID_HEADER",
    "CUSTOM_DISCOVERY_VERSION",
    "CUSTOM_NETWORK_ADDRESS_SCORE",
    "CUSTOM_NETWORK_ID_MAX",
    "CUSTOM_NETWORK_ID_MIN",
    "CUSTOM_NETWORK_SCHEMA",
    "CUSTOM_RESERVED_PARAM_NAMES",
    "CUSTOM_REVISION_HEADER",
    "CUSTOM_VERSIONS_HEADER",
    "STANDARD_NETWORK_ID_MAX",
    "VALID_ADDRESS_MODES",
    "CustomGeoBranchContext",
    "CustomGeoBranchHooks",
    "CustomLocationFilter",
    "CustomNetworkReadScope",
    "CustomNetworkRequestContext",
    "CustomProvidersQuery",
    "PinnedCustomNetwork",
    "build_custom_geo_branches",
    "current_unfiltered_custom_scope",
    "custom_batch_cache_headers",
    "custom_csv_projected_relation_sql",
    "custom_db_member_npis_sql",
    "custom_db_member_probe_sql",
    "custom_list_address_relation_sql",
    "custom_network_parameters",
    "custom_public_base_address_relation_sql",
    "extract_custom_network_headers",
    "fetch_custom_catalog_items",
    "fetch_custom_member_npis",
    "fetch_custom_network_stats_items",
    "fetch_custom_npi_locations_map",
    "fetch_custom_npi_memberships_map",
    "format_custom_fhir_catalog_items",
    "matched_custom_network_ids_for_npi",
    "merge_custom_locations_with_score_floor",
    "merge_membership_maps",
    "partition_network_ids",
    "read_custom_network_providers",
    "reset_unfiltered_custom_scope",
    "resolve_custom_network_read_scope",
    "resolve_scoped_batch_member_npis",
    "set_unfiltered_custom_scope",
]
