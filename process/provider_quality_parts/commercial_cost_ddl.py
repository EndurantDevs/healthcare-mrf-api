# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Isolated candidate schema DDL, indexing, set-based validation, and read-only grants."""

from __future__ import annotations

import os
import re
from typing import Any

from sqlalchemy import text

from api.provider_quality_commercial import GENERATION_TABLE

_SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")

BENCHMARK_COLUMNS = (
    "code_index",
    "code_system",
    "code",
    "billing_class",
    "negotiated_type_used",
    "is_eligible",
    "peer_n",
    "provider_set_n",
    "p10",
    "p20",
    "p40",
    "p50",
    "p60",
    "p80",
    "p90",
    "medicare_ref_amount",
    "sanity_low",
    "sanity_high",
    "commercial_to_medicare_median",
)

PROVIDER_COLUMNS = (
    "npi",
    "billing_class",
    "basket_kind",
    "log_rr",
    "log_rr_mad",
    "effective_code_n",
    "weight_coverage",
    "codes_considered",
    "codes_matched",
    "min_peer_n",
    "code_indices",
    "rate_cents",
)


def _quote(identifier: str) -> str:
    if not _SAFE_IDENT_RE.fullmatch(identifier):
        raise ValueError(f"Unsafe SQL identifier: {identifier!r}")
    return f'"{identifier}"'


def _qualified(schema: str, table: str) -> str:
    return f"{_quote(schema)}.{_quote(table)}"


async def create_candidate_schema(session: Any, gen_schema: str) -> None:
    """Create isolated plan_cost_gen_* schema with benchmark and provider tables (no FKs)."""
    q_gen = _quote(gen_schema)
    await session.execute(text(f"CREATE SCHEMA {q_gen}"))
    await session.execute(
        text(
            f"""
            CREATE TABLE {q_gen}."benchmark" (
                code_index smallint NOT NULL CHECK (code_index >= 0),
                code_system varchar(16) NOT NULL CHECK (btrim(code_system) <> ''),
                code varchar(32) NOT NULL CHECK (btrim(code) <> ''),
                billing_class varchar(16) NOT NULL CHECK (billing_class IN ('professional', 'institutional')),
                negotiated_type_used varchar(24) NOT NULL
                    CHECK (negotiated_type_used IN ('negotiated', 'fee schedule')),
                is_eligible boolean NOT NULL,
                peer_n integer NOT NULL CHECK (peer_n > 0),
                provider_set_n integer NOT NULL CHECK (provider_set_n >= 0),
                p10 numeric(12,2) NOT NULL CHECK (p10 > 0),
                p20 numeric(12,2) NOT NULL CHECK (p20 > 0),
                p40 numeric(12,2) NOT NULL CHECK (p40 > 0),
                p50 numeric(12,2) NOT NULL CHECK (p50 > 0),
                p60 numeric(12,2) NOT NULL CHECK (p60 > 0),
                p80 numeric(12,2) NOT NULL CHECK (p80 > 0),
                p90 numeric(12,2) NOT NULL CHECK (p90 > 0),
                medicare_ref_amount numeric(12,2),
                sanity_low numeric(12,2) NOT NULL CHECK (sanity_low > 0),
                sanity_high numeric(12,2) NOT NULL CHECK (sanity_high >= sanity_low),
                commercial_to_medicare_median double precision
            )
            """
        )
    )
    await session.execute(
        text(
            f"""
            CREATE TABLE {q_gen}."provider" (
                npi bigint NOT NULL CHECK (npi > 0),
                billing_class varchar(16) NOT NULL CHECK (billing_class IN ('professional', 'institutional')),
                basket_kind varchar(32),
                log_rr double precision,
                log_rr_mad double precision,
                effective_code_n double precision,
                weight_coverage double precision,
                codes_considered smallint NOT NULL DEFAULT 0 CHECK (codes_considered >= 0),
                codes_matched smallint NOT NULL DEFAULT 0 CHECK (codes_matched >= 0),
                min_peer_n integer,
                code_indices smallint[] NOT NULL,
                rate_cents bigint[] NOT NULL,
                CHECK (cardinality(code_indices) = cardinality(rate_cents))
            )
            """
        )
    )


async def index_and_validate_candidate(session: Any, gen_schema: str) -> None:
    """Create candidate PK/indexes, ANALYZE, and validate arrays and class-matched code_indices."""
    q_gen = _quote(gen_schema)
    await session.execute(text(f'ALTER TABLE {q_gen}."benchmark" ADD PRIMARY KEY (code_system, code, billing_class)'))
    await session.execute(text(f'CREATE UNIQUE INDEX benchmark_uidx_code_index ON {q_gen}."benchmark" (code_index)'))
    await session.execute(text(f'ALTER TABLE {q_gen}."provider" ADD PRIMARY KEY (npi, billing_class)'))
    await session.execute(text(f'ANALYZE {q_gen}."benchmark"'))
    await session.execute(text(f'ANALYZE {q_gen}."provider"'))

    bad_arrays = int(
        (
            await session.execute(
                text(
                    f"""
                    SELECT COUNT(*)
                    FROM {q_gen}."provider"
                    WHERE cardinality(code_indices) <> cardinality(rate_cents)
                       OR array_position(code_indices, NULL) IS NOT NULL
                       OR array_position(rate_cents, NULL) IS NOT NULL
                       OR EXISTS (SELECT 1 FROM unnest(rate_cents) AS rate_val WHERE rate_val <= 0)
                       OR EXISTS (
                           SELECT 1
                           FROM unnest(code_indices) WITH ORDINALITY AS u(idx, ord)
                           WHERE ord > 1 AND idx <= code_indices[ord - 1]
                       )
                    """
                )
            )
        ).scalar_one()
    )
    if bad_arrays > 0:
        raise ValueError(f"Candidate provider array validation failed ({bad_arrays} invalid rows)")

    orphan_codes = int(
        (
            await session.execute(
                text(
                    f"""
                    SELECT COUNT(*)
                    FROM (
                        SELECT DISTINCT billing_class, unnest(code_indices) AS idx
                        FROM {q_gen}."provider"
                    ) AS p
                    LEFT JOIN {q_gen}."benchmark" AS b
                      ON b.code_index = p.idx
                     AND b.billing_class = p.billing_class
                    WHERE b.code_index IS NULL
                    """
                )
            )
        ).scalar_one()
    )
    if orphan_codes > 0:
        raise ValueError(f"Candidate provider references {orphan_codes} unknown or cross-class benchmark indices")


async def grant_candidate_readonly_access(session: Any, schema: str, gen_schema: str) -> None:
    """Grant read-only SELECT access on the isolated generation schema to all API and export readers."""
    q_gen = _quote(gen_schema)
    ref_table = _qualified(schema, GENERATION_TABLE)
    grant_result = await session.execute(
        text(
            """
            SELECT r.rolname
            FROM pg_catalog.pg_roles AS r
            WHERE NOT r.rolsuper
              AND r.rolname <> current_user
              AND NOT starts_with(r.rolname, 'pg_')
              AND pg_catalog.has_table_privilege(r.oid, CAST(:ref_table AS regclass), 'SELECT')
            ORDER BY r.rolname
            """
        ),
        {"ref_table": ref_table},
    )
    reader_roles = {str(grant_row[0]) for grant_row in grant_result.all() if grant_row[0]}
    for env_key in ("HLTHPRT_DB_READER_USER", "HLTHPRT_SNAPSHOT_EXPORT_READER_USER"):
        configured_role = os.environ.get(env_key, "").strip()
        if configured_role:
            reader_roles.add(configured_role)
    for raw_extra in os.environ.get("HLTHPRT_DB_READER_ROLES", "").split(","):
        cleaned_extra = raw_extra.strip()
        if cleaned_extra:
            reader_roles.add(cleaned_extra)
    for role_name in sorted(reader_roles):
        if role_name.upper() == "PUBLIC" or not _SAFE_IDENT_RE.fullmatch(role_name):
            continue
        q_role = _quote(role_name)
        await session.execute(text(f"GRANT USAGE ON SCHEMA {q_gen} TO {q_role}"))
        await session.execute(text(f'GRANT SELECT ON TABLE {q_gen}."benchmark", {q_gen}."provider" TO {q_role}'))
