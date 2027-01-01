# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Taxonomy classification lookup, projection readiness, and nested taxonomy helpers."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from textwrap import dedent
from typing import Any

from sqlalchemy import select
from sqlalchemy.sql import text

from api.npi import npi_endpoint
from db.models import NUCCTaxonomy

_NPI_SEARCH_TAXONOMY_PROJECTION_READY_SQL = """
SELECT EXISTS (
    SELECT 1
      FROM pg_catalog.pg_index AS projection_index
      JOIN pg_catalog.pg_class AS projection_index_relation
        ON projection_index_relation.oid = projection_index.indexrelid
      JOIN pg_catalog.pg_am AS projection_index_method
        ON projection_index_method.oid = projection_index_relation.relam
      JOIN pg_catalog.pg_attribute AS projection_column
        ON projection_column.attrelid = projection_index.indrelid
       AND projection_column.attname = 'search_taxonomy_codes'
       AND NOT projection_column.attisdropped
     WHERE projection_index.indrelid = 'mrf.npi'::regclass
       AND projection_index_relation.relname = 'npi_idx_search_taxonomy_codes'
       AND projection_index_method.amname = 'gin'
       AND projection_index.indisvalid
       AND projection_index.indisready
       AND projection_index.indnkeyatts = 1
       AND projection_index.indexprs IS NULL
       AND projection_index.indpred IS NULL
       AND projection_index.indkey[0] = projection_column.attnum
       AND projection_column.attnotnull
       AND pg_catalog.format_type(
               projection_column.atttypid,
               projection_column.atttypmod
           ) = 'character varying[]'
);
"""


def _public_nested_taxonomy_rows(rows: Sequence[Any]) -> list[dict[str, Any]]:
    ep = npi_endpoint()
    excluded_columns = ep.PUBLIC_NESTED_TAXONOMY_EXCLUDED_COLUMNS
    public_rows: list[dict[str, Any]] = []
    seen_keys: set[str] = set()
    for entry in rows or []:
        if not isinstance(entry, Mapping):
            continue
        public_entry_map = {str(key): entry_val for key, entry_val in entry.items() if str(key) not in excluded_columns}
        if not public_entry_map:
            continue
        dedupe_key = json.dumps(public_entry_map, default=str, sort_keys=True, separators=(",", ":"))
        if dedupe_key in seen_keys:
            continue
        seen_keys.add(dedupe_key)
        public_rows.append(public_entry_map)
    return public_rows


async def _assert_npi_search_taxonomy_projection_ready() -> None:
    """Fail startup when an enabled projection is not sealed and indexed."""
    ep = npi_endpoint()
    if not ep.ENABLE_NPI_SEARCH_TAXONOMY_PROJECTION:
        return
    if await ep.db.scalar(text(ep._NPI_SEARCH_TAXONOMY_PROJECTION_READY_SQL)) is not True:
        raise RuntimeError("npi_search_taxonomy_projection_not_ready")


async def _get_taxonomy_codes_for_classification(classification: str, *, session: Any = None) -> list[str]:
    ep = npi_endpoint()
    key = str(classification or "").strip().lower()
    if not key:
        return []
    now = ep.time.time()
    cached = ep._CLASSIFICATION_TAXONOMY_CODES_CACHE.get(key)
    if cached and (now - cached[0]) < ep._TAXONOMY_CODES_CACHE_TTL_SECONDS:
        return list(cached[1])

    query = select(NUCCTaxonomy.code).where(NUCCTaxonomy.classification == classification)
    if session is not None:
        query_rows = await session.execute(query)
        taxonomy_codes = [taxonomy_row[0] for taxonomy_row in query_rows if taxonomy_row and taxonomy_row[0]]
    else:
        async with ep.db.acquire() as conn:
            query_rows = await conn.all(query)
        taxonomy_codes = [taxonomy_row[0] for taxonomy_row in query_rows if taxonomy_row and taxonomy_row[0]]
    ep._set_limited_classification_cache(
        ep._CLASSIFICATION_TAXONOMY_CODES_CACHE,
        key,
        taxonomy_codes,
        now,
    )
    return list(taxonomy_codes)


async def _classification_npi_rows(query: Any, taxonomy_codes: list[str], session: Any) -> Any:
    """Read taxonomy-matched NPI rows through either supported DB seam."""
    ep = npi_endpoint()
    if session is not None:
        query_result = await session.execute(
            query,
            {"taxonomy_codes": taxonomy_codes},
        )
        return query_result.all()
    async with ep.db.acquire() as connection:
        return await connection.all(
            query,
            taxonomy_codes=taxonomy_codes,
        )


def _classification_npi_values(taxonomy_npi_rows: Sequence[Any]) -> list[int]:
    """Normalize mapping and positional query rows into integer NPIs."""
    npi_values: list[int] = []
    for taxonomy_npi_row in taxonomy_npi_rows:
        mapping = getattr(taxonomy_npi_row, "_mapping", None)
        npi_value = mapping.get("npi") if mapping is not None else (taxonomy_npi_row[0] if taxonomy_npi_row else None)
        if npi_value is None:
            continue
        try:
            npi_values.append(int(npi_value))
        except TypeError, ValueError:
            continue
    return npi_values


async def _get_classification_npi_list(
    classification: str,
    *,
    primary_only: bool = True,
    session: Any = None,
) -> list[int]:
    """Return the publication-scoped NPI list for one taxonomy classification."""
    ep = npi_endpoint()
    classification_key = str(classification or "").strip().lower()
    if not classification_key:
        return []
    publication_identity = await ep._npi_canonical_publication_identity(session=session)
    cache_key = (
        f"{publication_identity}|{classification_key}|{'primary' if primary_only else 'all'}"
        if publication_identity is not None
        else None
    )
    now = ep.time.time()
    cached = ep._CLASSIFICATION_NPI_CACHE.get(cache_key) if cache_key else None
    if cached and (now - cached[0]) < ep._CLASSIFICATION_NPI_CACHE_TTL_SECONDS:
        return list(cached[1])

    taxonomy_codes = await ep._get_taxonomy_codes_for_classification(classification, session=session)
    if not taxonomy_codes:
        return []

    schema = ep._runtime_db_schema()
    query = text(
        f"""
        SELECT DISTINCT t.npi
         FROM {schema}.npi_taxonomy AS t
         WHERE t.healthcare_provider_taxonomy_code = ANY(:taxonomy_codes)
           {"AND t.healthcare_provider_primary_taxonomy_switch = 'Y'" if primary_only else ""}
         ORDER BY t.npi
        """
    )
    taxonomy_npi_rows = await ep._classification_npi_rows(
        query,
        taxonomy_codes,
        session,
    )
    npi_list = ep._classification_npi_values(taxonomy_npi_rows)

    if cache_key is not None:
        ep._set_limited_classification_cache(
            ep._CLASSIFICATION_NPI_CACHE,
            cache_key,
            npi_list,
            now,
        )
    return list(npi_list)


def _set_limited_classification_cache(
    cache: dict[str, tuple[float, Any]],
    key: str,
    value: Any,
    now: float,
) -> None:
    ep = npi_endpoint()
    cache[key] = (now, value)
    while len(cache) > ep._CLASSIFICATION_CACHE_MAX_KEYS:
        oldest_key = min(cache.items(), key=lambda entry: entry[1][0])[0]
        if oldest_key == key and len(cache) > 1:
            oldest_key = min(
                (
                    (candidate_key, candidate_value)
                    for candidate_key, candidate_value in cache.items()
                    if candidate_key != key
                ),
                key=lambda entry: entry[1][0],
            )[0]
        cache.pop(oldest_key, None)


def _taxonomy_group_subquery() -> str:
    return dedent(
        """
        (
            SELECT ARRAY_AGG(code) AS codes,
                   ARRAY_AGG(int_code) AS int_codes,
                   classification
              FROM mrf.nucc_taxonomy
             GROUP BY classification
        ) AS q
        """
    ).strip()
