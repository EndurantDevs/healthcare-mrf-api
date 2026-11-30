# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Rust-accelerated ZIP recovery keying and backfill component staging for OpenAddresses."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from typing import Any

from db.plan_release_storage import storage_identifier, storage_relation
from process.ext import address_batch, address_fast

_ZIP_RESTORE_BATCH_SIZE = 25_000
_BACKFILL_BATCH_SIZE = 25_000
_WINNERS_TEMP_TABLE = "oa_zip_restore_winners"
_KEYS_TEMP_TABLE = "oa_zip_restore_keys"
_MISSING_TEMP_TABLE = "oa_backfill_missing"

_ZIP_WINNERS_SQL = """
    CREATE TEMP TABLE {winners_table} ON COMMIT DROP AS
    WITH shard AS (
        SELECT *
          FROM {recovery_table}
         WHERE restore_bucket = :restore_bucket
    ),
    matches AS (
        SELECT
            r.*,
            z.zcta5ce AS restored_zip5
          FROM shard AS r
          JOIN tiger.zcta5 AS z
            ON z.the_geom && ST_SetSRID(ST_Point(r.long::double precision, r.lat::double precision), 4269)
           AND ST_Covers(z.the_geom, ST_SetSRID(ST_Point(r.long::double precision, r.lat::double precision), 4269))
          JOIN {schema}.geo_zip_lookup AS g
            ON g.zip_code = z.zcta5ce
           AND g.state = r.state_code
    )
    SELECT
        raw_hash,
        min(house_number) AS house_number,
        min(street_match_key) AS street_match_key,
        min(street_name) AS street_name,
        min(unit) AS unit,
        min(city_name) AS city_name,
        min(state_code) AS state_code,
        min(restored_zip5) AS zip5,
        min(lat) AS lat,
        min(long) AS long,
        min(source) AS source,
        min(data_id) AS data_id,
        min(job_id) AS job_id,
        min(feature_id) AS feature_id,
        min(accuracy) AS accuracy,
        min(source_updated) AS source_updated,
        min(imported_at) AS imported_at
      FROM matches
     GROUP BY raw_hash
    HAVING count(DISTINCT restored_zip5) = 1;
"""

_ZIP_STAGE_INSERT_SQL = """
    INSERT INTO {stage_table} (
        row_hash,
        address_key,
        identity_key,
        house_number,
        street_match_key,
        street_name,
        unit,
        city_name,
        state_code,
        zip5,
        zip5_source,
        zip5_restored_at,
        formatted_address,
        lat,
        long,
        source,
        data_id,
        job_id,
        feature_id,
        accuracy,
        source_updated,
        imported_at
    )
    SELECT
        encode(sha256(convert_to(concat_ws('|',
            COALESCE(w.source, ''),
            COALESCE(w.feature_id, ''),
            w.house_number,
            w.street_match_key,
            COALESCE(w.city_name, ''),
            w.state_code,
            w.zip5,
            to_char(w.lat, 'FM999999990.00000000'),
            to_char(w.long, 'FM999999990.00000000')
        ), 'UTF8')), 'hex') AS row_hash,
        k.address_key,
        k.identity_key,
        w.house_number,
        w.street_match_key,
        w.street_name,
        w.unit,
        w.city_name,
        w.state_code,
        w.zip5,
        'tiger_zcta_point' AS zip5_source,
        now() AS zip5_restored_at,
        concat_ws(', ',
            w.house_number || ' ' || w.street_name,
            NULLIF(w.unit, ''),
            NULLIF(w.city_name, ''),
            concat_ws(' ', w.state_code, w.zip5)
        ) AS formatted_address,
        w.lat,
        w.long,
        w.source,
        w.data_id,
        w.job_id,
        w.feature_id,
        w.accuracy,
        w.source_updated,
        w.imported_at
      FROM {winners_table} AS w
      JOIN {keys_table} AS k
        ON k.raw_hash = w.raw_hash
    ON CONFLICT (row_hash) DO NOTHING;
"""


def _can_use_native_staging(database: Any) -> bool:
    return address_batch.is_native_available() and all(
        callable(getattr(database, attr, None)) for attr in ("transaction", "all", "status")
    )


def _status_count(status_text: Any) -> int:
    if isinstance(status_text, int):
        return status_text
    if isinstance(status_text, str):
        parts = status_text.strip().split()
        if parts and parts[-1].isdigit():
            return int(parts[-1])
    return 0


def _combine_house_and_street(house_number: str | None, street_name: str | None) -> str | None:
    if house_number is None or street_name is None:
        return None
    return f"{house_number} {street_name}"


_BACKFILL_CANDIDATES_SQL = """
    SELECT
        address_key,
        substring(first_line from '^\\s*([0-9]+[A-Za-z]?)') AS house_number,
        regexp_replace(COALESCE(first_line, ''), '^\\s*[0-9]+[A-Za-z]?\\s*', '') AS street_after_house,
        city_norm,
        city_name,
        state_code,
        zip5
      FROM {archive_rel}
     WHERE lat IS NULL
       AND long IS NULL
       AND COALESCE(country_code, 'US') = 'US'
       AND precision = 'street'
       AND first_line IS NOT NULL
       AND state_code IS NOT NULL
       AND zip5 IS NOT NULL
       AND substring(first_line from '^\\s*([0-9]+[A-Za-z]?)') IS NOT NULL
{shard_filter}
       AND (CAST(:after_key AS uuid) IS NULL OR address_key > CAST(:after_key AS uuid))
     ORDER BY address_key
     LIMIT :batch_size;
"""


async def _has_populated_zip_winner_keys(database: Any) -> bool:
    """Compute canonical keys in Rust for every staged spatial ZIP recovery winner."""
    after_hash: str | None = None
    has_any_winner = False
    while True:
        winner_entries = list(
            await database.all(
                f"SELECT raw_hash, house_number, street_name, unit, city_name, state_code, zip5 "
                f"FROM {_WINNERS_TEMP_TABLE} "
                "WHERE (CAST(:after_hash AS text) IS NULL OR raw_hash > CAST(:after_hash AS text)) "
                "ORDER BY raw_hash LIMIT :batch_size;",
                after_hash=after_hash,
                batch_size=_ZIP_RESTORE_BATCH_SIZE,
            )
        )
        if not winner_entries:
            return has_any_winner
        has_any_winner = True
        canonical_entries = await asyncio.to_thread(
            address_fast.canonicalize_batch,
            [
                (
                    _combine_house_and_street(entry[1], entry[2]),
                    entry[3],
                    entry[4],
                    entry[5],
                    entry[6],
                    "US",
                )
                for entry in winner_entries
            ],
        )
        await database.status(
            f"INSERT INTO {_KEYS_TEMP_TABLE} (raw_hash, address_key, identity_key) "
            "SELECT h, ak, ik FROM unnest("
            "CAST(:hashes AS text[]), CAST(:addr_keys AS uuid[]), CAST(:ident_keys AS text[])"
            ") AS prepared(h, ak, ik);",
            hashes=[entry[0] for entry in winner_entries],
            addr_keys=[canonical["address_key"] for canonical in canonical_entries],
            ident_keys=[canonical["identity_key"] for canonical in canonical_entries],
        )
        after_hash = winner_entries[-1][0]


async def restore_zip_bucket(
    database: Any,
    *,
    schema: str,
    stage_table: str,
    recovery_table: str,
    bucket: int,
) -> int | None:
    """Restore one ZIP recovery bucket using Rust canonicalization, or return None to fall back."""
    if not _can_use_native_staging(database):
        return None
    schema_ident = storage_identifier(schema)
    stage_rel = storage_relation(schema, stage_table)
    recovery_rel = storage_relation(schema, recovery_table)
    async with database.transaction():
        await database.status(f"DROP TABLE IF EXISTS pg_temp.{_WINNERS_TEMP_TABLE};")
        await database.status(f"DROP TABLE IF EXISTS pg_temp.{_KEYS_TEMP_TABLE};")
        await database.status(
            _ZIP_WINNERS_SQL.format(
                winners_table=_WINNERS_TEMP_TABLE,
                recovery_table=recovery_rel,
                schema=schema_ident,
            ),
            restore_bucket=bucket,
        )
        await database.status(f"CREATE UNIQUE INDEX ON {_WINNERS_TEMP_TABLE} (raw_hash);")
        await database.status(
            f"CREATE TEMP TABLE {_KEYS_TEMP_TABLE} ("
            "raw_hash text PRIMARY KEY, address_key uuid, identity_key text"
            ") ON COMMIT DROP;"
        )
        if not await _has_populated_zip_winner_keys(database):
            return 0
        status_text = await database.status(
            _ZIP_STAGE_INSERT_SQL.format(
                stage_table=stage_rel,
                winners_table=_WINNERS_TEMP_TABLE,
                keys_table=_KEYS_TEMP_TABLE,
            )
        )
        return _status_count(status_text)


def _compute_backfill_missing_batch(candidate_entries: list[Any]) -> list[tuple[Any, ...]]:
    canonical_entries = address_fast.canonicalize_batch(
        [(entry[2], None, entry[4], entry[5], entry[6], "US") for entry in candidate_entries]
    )
    prepared_entries: list[tuple[Any, ...]] = []
    for entry, canonical in zip(candidate_entries, canonical_entries, strict=True):
        street_match_key = canonical["line1_norm"]
        if not street_match_key:
            continue
        existing_city = entry[3]
        resolved_city = existing_city if existing_city else (canonical["city_norm"] or None)
        prepared_entries.append((entry[0], entry[1], street_match_key, resolved_city, entry[5], entry[6]))
    return prepared_entries


async def _insert_backfill_missing_batch(database: Any, prepared_entries: list[tuple[Any, ...]]) -> None:
    if not prepared_entries:
        return
    await database.status(
        f"INSERT INTO {_MISSING_TEMP_TABLE} "
        "(address_key, house_number, street_match_key, city_norm, state_code, zip5) "
        "SELECT ak, hn, smk, cn, sc, z5 FROM unnest("
        "CAST(:addr_keys AS uuid[]), CAST(:houses AS text[]), CAST(:streets AS text[]), "
        "CAST(:cities AS text[]), CAST(:states AS text[]), CAST(:zips AS text[])"
        ") AS prepared(ak, hn, smk, cn, sc, z5);",
        addr_keys=[entry[0] for entry in prepared_entries],
        houses=[entry[1] for entry in prepared_entries],
        streets=[entry[2] for entry in prepared_entries],
        cities=[entry[3] for entry in prepared_entries],
        states=[entry[4] for entry in prepared_entries],
        zips=[entry[5] for entry in prepared_entries],
    )


async def _populate_backfill_missing_table(
    database: Any,
    *,
    archive_rel: str,
    shard_filter: str,
    filter_params_by_name: Mapping[str, Any],
) -> int:
    """Scan ungeocoded archive candidates once and populate a Rust-normalized temp table."""
    await database.status(f"DROP TABLE IF EXISTS pg_temp.{_MISSING_TEMP_TABLE};")
    await database.status(
        f"CREATE TEMP TABLE {_MISSING_TEMP_TABLE} ("
        "address_key uuid PRIMARY KEY, house_number text, street_match_key text, "
        "city_norm text, state_code text, zip5 text"
        ") ON COMMIT DROP;"
    )
    select_sql = _BACKFILL_CANDIDATES_SQL.format(archive_rel=archive_rel, shard_filter=shard_filter)
    after_key: Any = None
    staged_count = 0
    while True:
        candidate_entries = list(
            await database.all(
                select_sql,
                **filter_params_by_name,
                after_key=after_key,
                batch_size=_BACKFILL_BATCH_SIZE,
            )
        )
        if not candidate_entries:
            break
        prepared_entries = await asyncio.to_thread(_compute_backfill_missing_batch, candidate_entries)
        await _insert_backfill_missing_batch(database, prepared_entries)
        staged_count += len(prepared_entries)
        after_key = candidate_entries[-1][0]
    if staged_count:
        await database.status(f"CREATE INDEX ON {_MISSING_TEMP_TABLE} (state_code, zip5, house_number);")
        await database.status(f"ANALYZE {_MISSING_TEMP_TABLE};")
    return staged_count


@asynccontextmanager
async def staged_backfill_missing(
    database: Any,
    *,
    schema: str,
    archive_table: str,
    shard_filter: str,
    filter_params_by_name: Mapping[str, Any],
) -> AsyncIterator[str | None]:
    """Stage Rust-normalized missing archive components once per backfill shard transaction."""
    if not _can_use_native_staging(database):
        yield None
        return
    archive_rel = storage_relation(schema, archive_table)
    async with database.transaction():
        staged_count = await _populate_backfill_missing_table(
            database,
            archive_rel=archive_rel,
            shard_filter=shard_filter,
            filter_params_by_name=filter_params_by_name,
        )
        if not staged_count:
            yield ""
            return
        try:
            yield (
                "SELECT m.address_key, m.house_number, m.street_match_key, m.city_norm, m.state_code, m.zip5 "
                f"FROM {_MISSING_TEMP_TABLE} AS m "
                f"JOIN {archive_rel} AS live_arch ON live_arch.address_key = m.address_key "
                "WHERE live_arch.lat IS NULL AND live_arch.long IS NULL"
            )
        finally:
            await database.status(f"DROP TABLE IF EXISTS pg_temp.{_MISSING_TEMP_TABLE};")
