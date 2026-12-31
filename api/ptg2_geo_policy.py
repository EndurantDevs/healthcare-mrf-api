# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Fail-closed spatial policy for provider addresses used in pricing."""

from __future__ import annotations

import re
from collections.abc import Mapping
from contextlib import asynccontextmanager
from contextvars import ContextVar
from typing import Any

from sanic.exceptions import ServiceUnavailable
from sqlalchemy import text

from api.ptg2_address_policy import postal_box_address_sql
from api.ptg2_geo_projection import (
    _PROJECTION_DEPENDENCIES,
    GEO_ASSURANCE_STATE_TABLE,
    GEO_ASSURANCE_VERSION,
    GeoProjectionValidity,
    active_geo_projection_validity,
    projected_boolean_sql,
    projection_dependency_relation_sql,
    projection_generation_probe_sql,
    projection_named_dependency_lock_sql,
    reset_geo_projection_validity,
    retained_tiger_children_sql,
    set_geo_projection_validity,
    validate_projection_dependency_qnames,
)

_REFERENCE_READ: ContextVar[tuple[str, Any] | None] = ContextVar("provider_geo_reference_read", default=None)
_REFERENCE_SESSION: ContextVar[tuple[int, str] | None] = ContextVar("provider_geo_reference_session", default=None)
_GEO_SCOPE_CACHE: ContextVar[dict[tuple[Any, ...], Any] | None] = ContextVar("provider_geo_scope_cache", default=None)


def _unpack_reference_state(raw_state: Any) -> tuple[Any, Any, Any]:
    """Unpack the 3-field JSON state while staying compatible with raw bindings mocks."""
    if (
        isinstance(raw_state, Mapping)
        and "active_dependency_bindings" in raw_state
        and set(raw_state).issubset(
            {"active_geo_assurance_version", "active_dependency_bindings", "active_relation_signature"}
        )
    ):
        return (
            raw_state.get("active_geo_assurance_version"),
            raw_state.get("active_dependency_bindings"),
            raw_state.get("active_relation_signature"),
        )
    return None, raw_state, None


async def _read_reference_bindings(session, schema_name):
    """Select local active TIGER names while keeping mutable evidence current."""
    state = f'"{schema_name}"."{GEO_ASSURANCE_STATE_TABLE}"'
    raw_state = None
    if await session.scalar(text("SELECT to_regclass(:state) IS NOT NULL"), {"state": state}):
        await session.execute(text(f"LOCK TABLE {state} IN ACCESS SHARE MODE"))
        raw_state = await session.scalar(
            text(
                f"SELECT jsonb_build_object("
                f"'active_geo_assurance_version', active_geo_assurance_version, "
                f"'active_dependency_bindings', active_dependency_bindings, "
                f"'active_relation_signature', active_relation_signature"
                f") FROM {state} WHERE singleton IS TRUE"
            )
        )
    version, bindings, signature = _unpack_reference_state(raw_state)
    if bindings is None:
        if await session.scalar(text("SELECT " + retained_tiger_children_sql())):
            raise ValueError("geo reference selection is unavailable")
        return None, None
    if not isinstance(bindings, Mapping) or any(
        not isinstance(binding_entry, Mapping)
        or set(binding_entry)
        not in ({"schema_name", "table_name"}, {"schema_name", "table_name", "relation_oid", "relfilenode"})
        for binding_entry in bindings.values()
    ):
        raise ValueError("geo reference selection is invalid")
    names = validate_projection_dependency_qnames(
        schema_name,
        {
            key: {field: binding_entry[field] for field in ("schema_name", "table_name")}
            for key, binding_entry in bindings.items()
        },
    )
    selected_by_name = {
        f"{schema or schema_name}.{name}": {"schema_name": schema or schema_name, "table_name": name}
        for schema, name in _PROJECTION_DEPENDENCIES
    }
    tiger_schema = names["tiger.zip_state"]["schema_name"]
    if not (tiger_schema == "tiger" or re.fullmatch(r"reference_family_archive_[0-9a-f]{32}", tiger_schema)):
        raise ValueError("geo reference selection is invalid")
    if tiger_schema == "tiger" and await session.scalar(text("SELECT " + retained_tiger_children_sql())):
        raise ValueError("geo reference selection is unavailable")
    for name in ("zip_state", "zcta5"):
        if names["tiger." + name] != {"schema_name": tiger_schema, "table_name": name}:
            raise ValueError("geo reference selection is invalid")
        selected_by_name["tiger." + name] = names["tiger." + name]
    await session.execute(text(projection_named_dependency_lock_sql(schema_name, selected_by_name)))
    return selected_by_name, (version, names, signature)


def _python_signature_matches_stored_bindings(
    schema_name: str,
    version: Any,
    stored_names: Mapping[str, Mapping[str, str]],
    signature: Any,
) -> tuple[bool, bool, list[str] | None, list[str]]:
    """Validate version, stored 6-dependency QName signature, archive TIGER, and NPPES key in Python."""
    if version != GEO_ASSURANCE_VERSION or not isinstance(signature, Mapping):
        return False, False, None, []
    npi_gen_key = f"{schema_name}.npi_result_generation"
    expected_signature = {key: [binding["schema_name"], binding["table_name"]] for key, binding in stored_names.items()}
    actual_without_npi = {key: value for key, value in signature.items() if key != npi_gen_key}
    if actual_without_npi != expected_signature:
        return False, False, None, []
    zcta = stored_names.get("tiger.zcta5") or {}
    zip_state = stored_names.get("tiger.zip_state") or {}
    tiger_schema = str(zcta.get("schema_name") or "")
    point_archive_valid = (
        bool(re.fullmatch(r"reference_family_archive_[0-9a-f]{32}", tiger_schema))
        and zcta.get("table_name") == "zcta5"
        and zip_state.get("schema_name") == tiger_schema
        and zip_state.get("table_name") == "zip_state"
    )
    npi_binding = stored_names.get(f"{schema_name}.npi_address") or {}
    raw_npi_gen = signature.get(npi_gen_key)
    expected_npi_gen: list[Any] | None = None
    if (
        npi_binding.get("schema_name") == schema_name
        and npi_binding.get("table_name") == "npi_address"
        and isinstance(raw_npi_gen, list)
        and len(raw_npi_gen) == 2
        and raw_npi_gen[0] is not None
        and raw_npi_gen[1] is not None
    ):
        expected_npi_gen = raw_npi_gen
    relation_refs = sorted(
        {
            f'"{schema_name}"."entity_address_unified"',
            *(f'"{binding["schema_name"]}"."{binding["table_name"]}"' for binding in stored_names.values()),
        }
    )
    return True, point_archive_valid, expected_npi_gen, relation_refs


async def _run_projection_generation_probe(
    session: Any,
    schema_name: str,
    relation_refs: list[str],
    *,
    include_npi_generation: bool,
    use_savepoint: bool,
) -> Mapping[str, Any]:
    """Execute the flat base-table and NPPES generation probe."""
    query_sql = text(
        projection_generation_probe_sql(
            schema_name,
            include_npi_generation=include_npi_generation,
        )
    )
    params_by_name = {"relation_refs": relation_refs, "expected_count": len(relation_refs)}
    if use_savepoint:
        async with session.begin_nested():
            probe_query_result = await session.execute(query_sql, params_by_name)
    else:
        probe_query_result = await session.execute(query_sql, params_by_name)
    return _capability_fields(probe_query_result.first())


async def _probe_geo_projection_validity(
    session: Any,
    schema_name: str,
    bindings: Mapping[str, Any] | None,
    state_snapshot: tuple[Any, Mapping[str, Mapping[str, str]], Any] | None,
) -> GeoProjectionValidity:
    """Validate portable logical projection freshness via Python checks + one flat catalog query."""
    if bindings is None or state_snapshot is None:
        return GeoProjectionValidity(schema_name=schema_name)
    if not callable(getattr(session, "execute", None)) or not callable(getattr(session, "begin_nested", None)):
        return GeoProjectionValidity(schema_name=schema_name)
    version, stored_names, signature = state_snapshot
    sig_ok, point_archive_valid, expected_npi_gen, relation_refs = _python_signature_matches_stored_bindings(
        schema_name, version, stored_names, signature
    )
    if not sig_ok or not relation_refs:
        return GeoProjectionValidity(schema_name=schema_name)
    from api.provider_profile_snapshot import snapshot_relation_available

    npi_gen_available = snapshot_relation_available(f"{schema_name}.npi_result_generation")
    attempts = (
        (False,)
        if expected_npi_gen is None or npi_gen_available is False
        else ((True,) if npi_gen_available is True else (True, False))
    )
    for include_npi_generation in attempts:
        try:
            probe_fields = await _run_projection_generation_probe(
                session,
                schema_name,
                relation_refs,
                include_npi_generation=include_npi_generation,
                use_savepoint=npi_gen_available is None and include_npi_generation,
            )
            state_valid = bool(probe_fields.get("all_plain_heaps"))
            live_npi_gen = probe_fields.get("npi_generation")
            npi_valid = bool(
                state_valid
                and include_npi_generation
                and expected_npi_gen is not None
                and isinstance(live_npi_gen, list)
                and live_npi_gen == expected_npi_gen
            )
            return GeoProjectionValidity(
                schema_name=schema_name,
                state_valid=state_valid,
                point_valid=state_valid and point_archive_valid,
                npi_valid=npi_valid,
            )
        except Exception:
            if include_npi_generation and npi_gen_available is None:
                continue
            return GeoProjectionValidity(schema_name=schema_name)
    return GeoProjectionValidity(schema_name=schema_name)


def geo_scope_cache_get(key: tuple[Any, ...]) -> tuple[bool, Any]:
    """Read a value from the active request-scoped geo cache when present."""
    cache = _GEO_SCOPE_CACHE.get()
    if cache is not None and key in cache:
        return True, cache[key]
    return False, None


def geo_scope_cache_set(key: tuple[Any, ...], value: Any) -> None:
    """Store a value in the active request-scoped geo cache when present."""
    cache = _GEO_SCOPE_CACHE.get()
    if cache is not None:
        cache[key] = value


@asynccontextmanager
async def provider_address_geo_references(session, *, schema_name, request_args=None):
    """Keep selected reference names inside the caller's existing read snapshot."""
    if request_args is not None and not any(
        request_args.get(name) not in (None, "", "null") for name in ("zip5", "zip", "lat", "long")
    ):
        yield None
        return
    schema_name = _validated_sql_identifier(schema_name, field_name="address schema")
    active_session = _REFERENCE_SESSION.get()
    active_read = _REFERENCE_READ.get()
    if active_session == (id(session), schema_name) and active_read is not None and active_read[0] == schema_name:
        yield active_read[1]
        return
    session_info = getattr(session, "info", None)
    tx_cache = (
        session_info.setdefault("_geo_reference_state_by_schema", {})
        if isinstance(session_info, dict) and session_info.get("api_reader_verified") is True
        else None
    )
    cached_state = tx_cache.get(schema_name) if isinstance(tx_cache, dict) else None
    if cached_state is not None:
        bindings, validity = cached_state
    else:
        try:
            bindings, state_snapshot = await _read_reference_bindings(session, schema_name)
        except ValueError as error:
            raise ServiceUnavailable("Provider data is temporarily unavailable.") from error
        validity = await _probe_geo_projection_validity(session, schema_name, bindings, state_snapshot)
        if isinstance(tx_cache, dict):
            tx_cache[schema_name] = (bindings, validity)
    token = _REFERENCE_READ.set((schema_name, bindings))
    session_token = _REFERENCE_SESSION.set((id(session), schema_name))
    validity_token = set_geo_projection_validity(validity)
    cache_token = _GEO_SCOPE_CACHE.set({}) if _GEO_SCOPE_CACHE.get() is None else None
    try:
        yield bindings
    finally:
        if cache_token is not None:
            _GEO_SCOPE_CACHE.reset(cache_token)
        reset_geo_projection_validity(validity_token)
        _REFERENCE_SESSION.reset(session_token)
        _REFERENCE_READ.reset(token)


def _reference_bindings(schema_name):
    selected = _REFERENCE_READ.get()
    return selected[1] if selected is not None and selected[0] == schema_name else None


def _reference_relation(schema_name, name):
    bindings = _reference_bindings(schema_name)
    relation = projection_dependency_relation_sql(schema_name, "tiger." + name, dependency_bindings=bindings)
    return "ONLY " + relation if bindings is not None else relation


_PROVIDER_ADDRESS_GEO_CAPABILITY_SQL = """
    SELECT
        to_regclass(:geo_zip_table) IS NOT NULL AS has_geo_zip,
        (
            SELECT COUNT(*) = 3
              FROM pg_catalog.pg_attribute
             WHERE attrelid = to_regclass(:geo_zip_table)
               AND attname IN ('zip_code', 'state', 'state_name')
               AND attnum > 0
               AND NOT attisdropped
        ) AS has_geo_zip_columns,
        to_regclass(:reference_zip_state_table) IS NOT NULL AS has_zip_state,
        (
            SELECT COUNT(*) = 2
              FROM pg_catalog.pg_attribute
             WHERE attrelid = to_regclass(:reference_zip_state_table)
               AND attname IN ('zip', 'stusps')
               AND attnum > 0
               AND NOT attisdropped
        ) AS has_zip_state_columns,
        to_regclass(:reference_zcta_table) IS NOT NULL AS has_zcta,
        (
            SELECT COUNT(*) = 2
              FROM pg_catalog.pg_attribute
             WHERE attrelid = to_regclass(:reference_zcta_table)
               AND attname IN ('zcta5ce', 'the_geom')
               AND attnum > 0
               AND NOT attisdropped
        ) AS has_zcta_columns,
        (
            to_regtype('public.geometry') IS NOT NULL
            AND to_regtype('public.geography') IS NOT NULL
            AND to_regprocedure('public.st_covers(public.geometry,public.geometry)') IS NOT NULL
            AND to_regprocedure('public.st_setsrid(public.geometry,integer)') IS NOT NULL
            AND to_regprocedure(
                'public.st_makepoint(double precision,double precision)'
            ) IS NOT NULL
            AND to_regprocedure(
                'public.st_dwithin(public.geography,public.geography,double precision,boolean)'
            ) IS NOT NULL
            AND to_regprocedure('public.postgis_typmod_srid(integer)') IS NOT NULL
            AND to_regprocedure('public.postgis_typmod_type(integer)') IS NOT NULL
        ) AS has_spatial_functions,
        COALESCE(
            (
                SELECT attribute.atttypid = to_regtype('public.geometry')
                       AND public.postgis_typmod_srid(attribute.atttypmod) = 4269
                       AND public.postgis_typmod_type(attribute.atttypmod) IN (
                           'Polygon', 'MultiPolygon'
                       )
                  FROM pg_attribute AS attribute
                 WHERE attribute.attrelid = to_regclass(:reference_zcta_table)
                   AND attribute.attname = 'the_geom'
                   AND attribute.attnum > 0
                   AND NOT attribute.attisdropped
            ),
            FALSE
        ) AS has_zcta_geometry_contract,
        EXISTS (
            SELECT 1
              FROM pg_index AS index_meta
              JOIN pg_class AS index_record
                ON index_record.oid = index_meta.indexrelid
              JOIN pg_am AS index_method
                ON index_method.oid = index_record.relam
              JOIN pg_attribute AS key_attribute
                ON key_attribute.attrelid = index_meta.indrelid
               AND key_attribute.attname = 'zcta5ce'
               AND key_attribute.attnum > 0
               AND NOT key_attribute.attisdropped
             WHERE index_meta.indrelid = to_regclass(:reference_zcta_table)
               AND index_record.relkind IN ('i', 'I')
               AND index_method.amname = 'btree'
               AND index_meta.indisvalid
               AND index_meta.indisready
               AND index_meta.indislive
               AND index_meta.indpred IS NULL
               AND index_meta.indnkeyatts >= 1
               AND index_meta.indkey[0] = key_attribute.attnum
        ) AS has_zcta_zip_index
"""

_PROVIDER_ADDRESS_GEO_CAPABILITY_FIELDS = (
    "has_geo_zip",
    "has_geo_zip_columns",
    "has_zip_state",
    "has_zip_state_columns",
    "has_zcta",
    "has_zcta_columns",
    "has_spatial_functions",
    "has_zcta_geometry_contract",
    "has_zcta_zip_index",
)

_SQL_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")


def _validated_sql_identifier(value: str, *, field_name: str) -> str:
    """Return one safe unquoted PostgreSQL identifier."""

    identifier = str(value or "")
    if not _SQL_IDENTIFIER.fullmatch(identifier):
        raise ValueError(f"{field_name} must be a simple PostgreSQL identifier")
    return identifier


def _display_zip5_sql(alias: str) -> str:
    alias = _validated_sql_identifier(alias, field_name="address alias")
    return f"NULLIF(LEFT(REGEXP_REPLACE(COALESCE({alias}.postal_code, ''), '[^0-9]', '', 'g'), 5), '')"


def _canonical_zip_state_sql(
    alias: str,
    schema_name: str,
    *,
    reference_aliases: tuple[str, str] | None = None,
) -> str:
    alias = _validated_sql_identifier(alias, field_name="address alias")
    schema_name = _validated_sql_identifier(
        schema_name,
        field_name="address schema",
    )
    displayed_state = f"UPPER(BTRIM(COALESCE({alias}.state_name, '')))"
    canonical_state = f"UPPER(BTRIM(COALESCE({alias}.state_code, '')))"
    canonical_zip = f"BTRIM(COALESCE({alias}.zip5, ''))"
    if reference_aliases is not None:
        geo_zip_alias, zip_state_alias = (
            _validated_sql_identifier(reference_alias, field_name="reference alias")
            for reference_alias in reference_aliases
        )
        return f"({geo_zip_alias}.zip_code IS NOT NULL OR {zip_state_alias}.zip IS NOT NULL)"
    return f"""(
        EXISTS (
            SELECT 1
              FROM {schema_name}.geo_zip_lookup AS address_zip
             WHERE address_zip.zip_code = {canonical_zip}
               AND UPPER(BTRIM(COALESCE(address_zip.state, ''))) = {canonical_state}
               AND {displayed_state} IN (
                    UPPER(BTRIM(COALESCE(address_zip.state, ''))),
                    UPPER(BTRIM(COALESCE(address_zip.state_name, '')))
               )
        )
        OR EXISTS (
            SELECT 1
              FROM {_reference_relation(schema_name, "zip_state")} AS address_zip_state
             WHERE address_zip_state.zip = {canonical_zip}
               AND UPPER(BTRIM(COALESCE(address_zip_state.stusps, ''))) = {canonical_state}
               AND {displayed_state} = UPPER(BTRIM(COALESCE(address_zip_state.stusps, '')))
        )
    )"""


def provider_address_identity_reference_joins_sql(
    alias: str,
    *,
    schema_name: str,
    geo_zip_alias: str,
    zip_state_alias: str,
    dependency_bindings=None,
) -> str:
    """Join the same canonical postal references used by legacy assurance."""

    alias = _validated_sql_identifier(alias, field_name="address alias")
    schema_name = _validated_sql_identifier(schema_name, field_name="address schema")
    geo_zip_alias = _validated_sql_identifier(geo_zip_alias, field_name="reference alias")
    zip_state_alias = _validated_sql_identifier(zip_state_alias, field_name="reference alias")
    displayed_state = f"UPPER(BTRIM(COALESCE({alias}.state_name, '')))"
    canonical_state = f"UPPER(BTRIM(COALESCE({alias}.state_code, '')))"
    canonical_zip = f"BTRIM(COALESCE({alias}.zip5, ''))"
    dependency_bindings = dependency_bindings if dependency_bindings is not None else _reference_bindings(schema_name)
    geo_relation = projection_dependency_relation_sql(
        schema_name, f"{schema_name}.geo_zip_lookup", dependency_bindings=dependency_bindings
    )
    zip_relation = projection_dependency_relation_sql(
        schema_name, "tiger.zip_state", dependency_bindings=dependency_bindings
    )
    return f"""LEFT JOIN {geo_relation} AS {geo_zip_alias}
      ON {geo_zip_alias}.zip_code = {canonical_zip}
     AND UPPER(BTRIM(COALESCE({geo_zip_alias}.state, ''))) = {canonical_state}
     AND {displayed_state} IN (
          UPPER(BTRIM(COALESCE({geo_zip_alias}.state, ''))),
          UPPER(BTRIM(COALESCE({geo_zip_alias}.state_name, '')))
     )
    LEFT JOIN {zip_relation} AS {zip_state_alias}
      ON {zip_state_alias}.zip = {canonical_zip}
     AND UPPER(BTRIM(COALESCE({zip_state_alias}.stusps, ''))) = {canonical_state}
     AND {displayed_state} = UPPER(BTRIM(COALESCE({zip_state_alias}.stusps, '')))"""


def provider_address_identity_coherence_sql(
    alias: str,
    *,
    schema_name: str,
    use_projection: bool = True,
    reference_aliases: tuple[str, str] | None = None,
) -> str:
    """Require displayed and canonical US postal identity to agree."""

    alias = _validated_sql_identifier(alias, field_name="address alias")
    normalized_country = f"UPPER(BTRIM(COALESCE({alias}.country_code, '')))"
    canonical_zip_sql = _canonical_zip_state_sql(
        alias,
        schema_name,
        reference_aliases=reference_aliases,
    )
    row_local_legacy_sql = f"""(
        {alias}.address_key IS NOT NULL
        AND NULLIF(BTRIM(COALESCE({alias}.zip5, '')), '') IS NOT NULL
        AND NULLIF(BTRIM(COALESCE({alias}.state_code, '')), '') IS NOT NULL
        AND {normalized_country} IN (
            'US', 'USA', 'UNITED STATES', 'UNITED STATES OF AMERICA', '840'
        )
        AND {_display_zip5_sql(alias)} = BTRIM({alias}.zip5)
        AND NOT {postal_box_address_sql(alias)}
    )"""
    legacy_sql = f"""(
        {alias}.address_key IS NOT NULL
        AND NOT {postal_box_address_sql(alias)}
        AND NULLIF(BTRIM(COALESCE({alias}.zip5, '')), '') IS NOT NULL
        AND NULLIF(BTRIM(COALESCE({alias}.state_code, '')), '') IS NOT NULL
        AND {_display_zip5_sql(alias)} = BTRIM({alias}.zip5)
        AND {normalized_country} IN (
            'US', 'USA', 'UNITED STATES', 'UNITED STATES OF AMERICA', '840'
        )
        AND {canonical_zip_sql}
    )"""
    if not use_projection:
        return legacy_sql
    validity = active_geo_projection_validity(schema_name)
    if reference_aliases is None and validity is not None and validity.state_valid:
        return (
            f"((({alias}.geo_assurance_version = {GEO_ASSURANCE_VERSION} "
            f"AND {alias}.geo_identity_coherent IS TRUE) "
            f"OR {row_local_legacy_sql}) "
            f"AND {canonical_zip_sql})"
        )
    return projected_boolean_sql(
        alias,
        "geo_identity_coherent",
        schema_name=schema_name,
        legacy_sql=legacy_sql,
    )


def provider_address_point_coherence_sql(
    alias: str,
    *,
    schema_name: str | None = None,
    use_projection: bool = True,
    zcta_alias: str | None = None,
) -> str:
    """Require one usable point to fall inside its address ZIP polygon."""

    alias = _validated_sql_identifier(alias, field_name="address alias")
    zcta_alias = _validated_sql_identifier(zcta_alias, field_name="reference alias") if zcta_alias else None
    point_covered_sql = (
        f"""public.ST_Covers(
                    {zcta_alias}.the_geom,
                    public.ST_SetSRID(
                        public.ST_MakePoint(
                            {alias}.long::double precision,
                            {alias}.lat::double precision
                        ),
                        4269
                    )
               )"""
        if zcta_alias
        else f"""EXISTS (
            SELECT 1
              FROM {_reference_relation(schema_name or "mrf", "zcta5")} AS address_zcta
             WHERE address_zcta.zcta5ce = BTRIM({alias}.zip5)
               AND public.ST_Covers(
                    address_zcta.the_geom,
                    public.ST_SetSRID(
                        public.ST_MakePoint(
                            {alias}.long::double precision,
                            {alias}.lat::double precision
                        ),
                        4269
                    )
               )
        )"""
    )
    legacy_sql = f"""(
        {alias}.lat IS NOT NULL
        AND {alias}.long IS NOT NULL
        AND {alias}.lat::double precision BETWEEN -90.0 AND 90.0
        AND {alias}.long::double precision BETWEEN -180.0 AND 180.0
        AND {point_covered_sql}
    )"""
    if not use_projection:
        return legacy_sql
    if schema_name is None:
        raise ValueError("schema_name is required when using geo projection")
    validity = active_geo_projection_validity(schema_name)
    if _reference_bindings(schema_name) is not None and not (validity is not None and validity.point_valid):
        return legacy_sql
    return projected_boolean_sql(
        alias,
        "geo_point_coherent",
        schema_name=schema_name,
        legacy_sql=legacy_sql,
    )


def provider_address_point_reference_join_sql(
    alias: str,
    *,
    zcta_alias: str,
    schema_name: str = "mrf",
    dependency_bindings=None,
) -> str:
    """Join the ZIP polygon used by the legacy point-coherence predicate."""

    alias = _validated_sql_identifier(alias, field_name="address alias")
    zcta_alias = _validated_sql_identifier(zcta_alias, field_name="reference alias")
    dependency_bindings = dependency_bindings if dependency_bindings is not None else _reference_bindings(schema_name)
    relation = projection_dependency_relation_sql(schema_name, "tiger.zcta5", dependency_bindings=dependency_bindings)
    return f"JOIN {relation} AS {zcta_alias} ON {zcta_alias}.zcta5ce = BTRIM({alias}.zip5)"


def provider_address_location_filter_sql(
    alias: str,
    *,
    schema_name: str,
    exact_zip_predicate: str | None,
    radius_predicates: list[str],
) -> str | None:
    """Compose exact-ZIP fallback and address-bound radius eligibility."""

    if not exact_zip_predicate and not radius_predicates:
        return None
    identity_sql = provider_address_identity_coherence_sql(
        alias,
        schema_name=schema_name,
    )
    point_sql = provider_address_point_coherence_sql(
        alias,
        schema_name=schema_name,
    )
    missing_point_sql = f"({alias}.lat IS NULL AND {alias}.long IS NULL)"
    radius_sql = " AND ".join(radius_predicates)
    radius_branch = f"({point_sql} AND ({radius_sql}))" if radius_sql else None
    if exact_zip_predicate and radius_branch:
        exact_without_point = f"({exact_zip_predicate} AND {missing_point_sql})"
        return f"({identity_sql} AND ({exact_without_point} OR {radius_branch}))"
    if exact_zip_predicate:
        return f"({exact_zip_predicate} AND {identity_sql} AND ({missing_point_sql} OR {point_sql}))"
    return f"({identity_sql} AND {radius_branch})" if radius_branch else None


def _capability_fields(result_row: Any) -> Mapping[str, Any]:
    fields = getattr(result_row, "_mapping", None)
    if isinstance(fields, Mapping):
        return fields
    return {}


def _cached_geo_capability(session: Any, schema_name: str, reference_schema: str) -> bool | None:
    """Return a cached geo capability boolean from request or verified reader metadata."""
    from api.reader_metadata_cache import bind_metadata_get, reader_metadata_get

    cache_key = ("geo_capability", id(session), schema_name, reference_schema)
    found, cached_value = geo_scope_cache_get(cache_key)
    if found:
        return bool(cached_value)
    session_info = getattr(session, "info", None)
    if not (isinstance(session_info, dict) and session_info.get("api_reader_verified") is True):
        return None
    metadata_key = f"{schema_name}:{reference_schema}"
    for getter in (reader_metadata_get, bind_metadata_get):
        found_meta, cached_meta = getter(session, "geo_capability", metadata_key)
        if found_meta:
            geo_scope_cache_set(cache_key, bool(cached_meta))
            return bool(cached_meta)
    return None


def _store_geo_capability(session: Any, schema_name: str, reference_schema: str, available: bool) -> None:
    """Memoize a geo capability check in request scope and verified reader caches."""
    from api.reader_metadata_cache import bind_metadata_set, reader_metadata_set

    geo_scope_cache_set(("geo_capability", id(session), schema_name, reference_schema), available)
    session_info = getattr(session, "info", None)
    if isinstance(session_info, dict) and session_info.get("api_reader_verified") is True:
        metadata_key = f"{schema_name}:{reference_schema}"
        reader_metadata_set(session, "geo_capability", metadata_key, available, ttl_seconds=60.0 if available else 5.0)
        bind_metadata_set(
            session,
            "geo_capability",
            metadata_key,
            available,
            positive_ttl=60.0,
            negative_ttl=5.0,
            is_positive=available,
        )


async def is_provider_address_geo_capability_available(
    session: Any,
    *,
    schema_name: str,
    reference_schema: str = "tiger",
) -> bool:
    """Check canonical ZIP and polygon dependencies for a real API session."""
    try:
        schema_name = _validated_sql_identifier(schema_name, field_name="address schema")
        reference_schema = _validated_sql_identifier(reference_schema, field_name="spatial reference schema")
        bindings = _reference_bindings(schema_name)
        if bindings is not None:
            reference_schema = bindings["tiger.zip_state"]["schema_name"]
    except ValueError:
        return False
    execute = getattr(session, "execute", None)
    begin_nested = getattr(session, "begin_nested", None)
    if not callable(execute) or not callable(begin_nested):
        return False
    cached_available = _cached_geo_capability(session, schema_name, reference_schema)
    if cached_available is not None:
        return cached_available
    try:
        async with begin_nested():
            capability_query_result = await execute(
                text(_PROVIDER_ADDRESS_GEO_CAPABILITY_SQL),
                {
                    "geo_schema": schema_name,
                    "geo_zip_table": f"{schema_name}.geo_zip_lookup",
                    "reference_schema": reference_schema,
                    "reference_zip_state_table": f"{reference_schema}.zip_state",
                    "reference_zcta_table": f"{reference_schema}.zcta5",
                },
            )
        fields = _capability_fields(capability_query_result.first())
        available = all(bool(fields.get(field)) for field in _PROVIDER_ADDRESS_GEO_CAPABILITY_FIELDS)
        _store_geo_capability(session, schema_name, reference_schema, available)
        return available
    except Exception:
        return False


__all__ = [
    "geo_scope_cache_get",
    "geo_scope_cache_set",
    "is_provider_address_geo_capability_available",
    "provider_address_identity_coherence_sql",
    "provider_address_identity_reference_joins_sql",
    "provider_address_location_filter_sql",
    "provider_address_point_coherence_sql",
    "provider_address_point_reference_join_sql",
    "provider_address_geo_references",
]
