# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Global content-addressed PTG procedure code dictionary and dual-read serving."""

from __future__ import annotations

import hashlib
import os
import re
import struct
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any, Mapping

from sqlalchemy import text

from process.ptg_parts.db_tables import _quote_ident

PTG2_CODE_TOKEN_TABLE = "ptg2_code_token"
PTG2_CODE_DICT_TABLE = "ptg2_code_dict"
PTG2_SNAPSHOT_CODE_SCOPE_TABLE = "ptg2_snapshot_code_scope"
PTG2_SNAPSHOT_CODE_MAP_TABLE = "ptg2_snapshot_code_map"
PTG2_CODE_DICT_ALL_TABLES = (
    PTG2_CODE_TOKEN_TABLE,
    PTG2_CODE_DICT_TABLE,
    PTG2_SNAPSHOT_CODE_SCOPE_TABLE,
    PTG2_SNAPSHOT_CODE_MAP_TABLE,
)
PTG2_CODE_DICT_SNAPSHOT_TABLES = (
    PTG2_SNAPSHOT_CODE_MAP_TABLE,
    PTG2_SNAPSHOT_CODE_SCOPE_TABLE,
)
PTG2_CODE_DICT_STORAGE_CONTRACT = "ptg2_code_dict_v1"
PTG2_CODE_STORAGE_MODE_ENV = "HLTHPRT_PTG2_CODE_STORAGE_MODE"
PTG2_CODE_STORAGE_MODES = frozenset({"dual", "dict_only", "legacy"})
_CODE_DICT_HASH_HEADER = b"PTG2CODEDICT\x00\x01"
_CODE_DICT_HASH_HEADER_HEX = _CODE_DICT_HASH_HEADER.hex()
_NATURAL_LEAN_CODE_DOMAIN = b"healthporta.ptg2.v3.serving-code-identity\x00"
_NATURAL_LEAN_CODE_VERSION = 4
_SAFE_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")


class PTG2CodeDictError(RuntimeError):
    """Raised when global PTG code dictionary state or metadata is inconsistent."""


@dataclass(frozen=True)
class CodeDictPublishSummary:
    """Counts recorded when publishing a snapshot's staged codes into the global dictionary."""

    snapshot_key: int
    code_count: int
    serving_rate_count: int
    storage_mode: str


def _safe_sql_alias(alias: str) -> str:
    if not _SAFE_IDENTIFIER_RE.fullmatch(alias):
        raise ValueError(f"Unsafe SQL alias identifier: {alias!r}")
    return alias


def row_to_dict(db_entry: Any) -> dict[str, Any]:
    """Convert a SQLAlchemy Row or Mapping into a plain dictionary."""

    if db_entry is None:
        return {}
    if isinstance(db_entry, Mapping):
        return dict(db_entry)
    entry_mapping = getattr(db_entry, "_mapping", None)
    return dict(entry_mapping) if entry_mapping is not None else dict(db_entry)


def _first_mapping(query_output: Any) -> dict[str, Any]:
    if query_output is None:
        return {}
    first_fn = getattr(query_output, "first", None)
    if callable(first_fn):
        return row_to_dict(first_fn())
    one_fn = getattr(query_output, "one", None)
    if callable(one_fn):
        return row_to_dict(one_fn())
    if isinstance(query_output, Iterable):
        return row_to_dict(next(iter(query_output), None))
    return {}


def resolve_code_storage_mode(explicit_mode: str | None = None) -> str:
    """Return the configured write mode ('dual', 'dict_only', or 'legacy')."""

    raw_mode = explicit_mode if explicit_mode is not None else os.getenv(PTG2_CODE_STORAGE_MODE_ENV, "dual")
    normalized_mode = str(raw_mode or "dual").strip().lower()
    if normalized_mode not in PTG2_CODE_STORAGE_MODES:
        raise ValueError(
            f"Unsupported {PTG2_CODE_STORAGE_MODE_ENV}={raw_mode!r}; expected one of {sorted(PTG2_CODE_STORAGE_MODES)}"
        )
    return normalized_mode


def code_dict_content_sha256(
    reported_code_system: str | None,
    reported_code: str | None,
    negotiation_arrangement: str | None,
    billing_code_type_version: str | None,
    source_name: str | None,
    source_description: str | None,
) -> bytes:
    """Compute the collision-free 32-byte digest matching sql_code_dict_content_sha256."""

    hasher = hashlib.sha256(_CODE_DICT_HASH_HEADER)
    for text_field in (
        reported_code_system,
        reported_code,
        negotiation_arrangement,
        billing_code_type_version,
        source_name,
        source_description,
    ):
        if text_field is None:
            hasher.update(b"\x00")
        else:
            utf8_bytes = text_field.encode("utf-8")
            hasher.update(b"\x01" + struct.pack(">i", len(utf8_bytes)) + utf8_bytes)
    return hasher.digest()


def sql_code_dict_content_sha256(alias: str) -> str:
    """Return a native PostgreSQL sha256 expression byte-identical to code_dict_content_sha256."""

    checked_alias = _safe_sql_alias(alias)
    field_fragments = [
        f"CASE WHEN {checked_alias}.{column_name} IS NULL THEN '\\x00'::bytea "
        f"ELSE '\\x01'::bytea || pg_catalog.int4send(pg_catalog.octet_length({checked_alias}.{column_name})) "
        f"|| pg_catalog.convert_to({checked_alias}.{column_name}, 'UTF8') END"
        for column_name in (
            "reported_code_system",
            "reported_code",
            "negotiation_arrangement",
            "billing_code_type_version",
            "source_name",
            "source_description",
        )
    ]
    joined_fragments = "\n        || ".join(field_fragments)
    return f"pg_catalog.sha256('\\x{_CODE_DICT_HASH_HEADER_HEX}'::bytea\n        || {joined_fragments})"


def natural_lean_code_global_id_128(
    coverage_scope_id: bytes,
    reported_code_system: str | None,
    reported_code: str | None,
    negotiation_arrangement: str | None,
    billing_code_type_version: str | None,
    source_name: str | None,
    source_description: str | None,
) -> bytes:
    """Reconstruct the exact 16-byte strict-V3 code_global_id_128 produced by ptg2_scanner."""

    if len(coverage_scope_id) != 32:
        raise ValueError("coverage_scope_id must be exactly 32 bytes")
    hasher = hashlib.sha256()
    hasher.update(_NATURAL_LEAN_CODE_DOMAIN)
    hasher.update(struct.pack(">I", _NATURAL_LEAN_CODE_VERSION))
    hasher.update(b"\x01" + struct.pack(">Q", len(coverage_scope_id)) + coverage_scope_id)
    for text_field in (
        reported_code_system,
        reported_code,
        negotiation_arrangement,
        billing_code_type_version,
        source_name,
        source_description,
    ):
        if text_field is None:
            hasher.update(b"\x00")
        else:
            utf8_bytes = text_field.encode("utf-8")
            hasher.update(b"\x01" + struct.pack(">Q", len(utf8_bytes)) + utf8_bytes)
    return hasher.digest()[:16]


def code_dict_serving_relation_sql(schema_name: str) -> str:
    """Return the flattenable SQL relation projecting dictionary-backed snapshot codes."""

    quoted_schema = _quote_ident(schema_name)
    return (
        f"(SELECT map.snapshot_key, map.code_key, scope.coverage_scope_id, "
        f"tok.reported_code_system, tok.reported_code, dict.negotiation_arrangement, "
        f"dict.billing_code_type_version, dict.source_name, dict.source_description, map.rate_count "
        f"FROM {quoted_schema}.{_quote_ident(PTG2_SNAPSHOT_CODE_MAP_TABLE)} AS map "
        f"JOIN {quoted_schema}.{_quote_ident(PTG2_SNAPSHOT_CODE_SCOPE_TABLE)} AS scope "
        f"ON scope.snapshot_key = map.snapshot_key "
        f"JOIN {quoted_schema}.{_quote_ident(PTG2_CODE_TOKEN_TABLE)} AS tok "
        f"ON tok.code_token_id = map.code_token_id "
        f"JOIN {quoted_schema}.{_quote_ident(PTG2_CODE_DICT_TABLE)} AS dict "
        f"ON dict.code_dict_id = map.code_dict_id)"
    )


def resolve_shared_v3_code_relation(serving_tables: Any | None, *, default_schema: str) -> str:
    """Return the SQL relation projecting snapshot code metadata for legacy or dictionary snapshots."""

    binding = getattr(serving_tables, "physical_binding", None)
    if getattr(serving_tables, "uses_code_dict", False):
        schema_name = binding.schema_name if binding is not None else default_schema
        return code_dict_serving_relation_sql(schema_name)
    return binding.relation("ptg2_v3_code") if binding else f"{default_schema}.ptg2_v3_code"


async def has_code_dict_tables(session: Any, *, schema_name: str) -> bool:
    """Return True when all four global code dictionary relations exist in schema_name."""

    if not _is_live_sqlalchemy_session(session):
        return False
    quoted_schema = _quote_ident(schema_name)
    regclass_by_table = {
        table_name: f"{quoted_schema}.{_quote_ident(table_name)}" for table_name in PTG2_CODE_DICT_ALL_TABLES
    }
    select_expr = ", ".join(
        f"to_regclass(:{table_name}) IS NOT NULL AS {table_name}" for table_name in regclass_by_table
    )
    availability_output = await session.execute(text(f"SELECT {select_expr}"), regclass_by_table)
    availability_by_name = _first_mapping(availability_output)
    if not availability_by_name:
        return False
    present_count = sum(bool(availability_by_name.get(name)) for name in regclass_by_table)
    if present_count not in (0, len(regclass_by_table)):
        raise PTG2CodeDictError("PTG global code dictionary schema installation is partial")
    return present_count == len(regclass_by_table)


def _is_live_sqlalchemy_session(session: Any) -> bool:
    return callable(getattr(session, "connection", None)) or callable(getattr(session, "get_bind", None))


async def has_snapshot_code_dict_scope(
    session: Any,
    *,
    schema_name: str,
    snapshot_key: int,
    expected_coverage_scope_id: str | None = None,
    expected_code_count: int | None = None,
    has_explicit_manifest: bool = False,
) -> bool:
    """Check whether snapshot_key is published in ptg2_snapshot_code_scope and validate its header."""

    if snapshot_key <= 0:
        return False
    if not has_explicit_manifest and not _is_live_sqlalchemy_session(session):
        return False
    if not await has_code_dict_tables(session, schema_name=schema_name):
        if has_explicit_manifest:
            raise PTG2CodeDictError("PTG snapshot declares code dictionary storage but tables are missing")
        return False
    quoted_schema = _quote_ident(schema_name)
    scope_output = await session.execute(
        text(
            f"SELECT encode(coverage_scope_id, 'hex') AS coverage_scope_hex, code_count "
            f"FROM {quoted_schema}.{_quote_ident(PTG2_SNAPSHOT_CODE_SCOPE_TABLE)} "
            f"WHERE snapshot_key = :snapshot_key"
        ),
        {"snapshot_key": int(snapshot_key)},
    )
    scope_by_field = _first_mapping(scope_output)
    if not scope_by_field:
        if has_explicit_manifest:
            raise PTG2CodeDictError("PTG snapshot declares code dictionary storage but has no scope row")
        return False
    if (
        expected_coverage_scope_id is not None
        and str(scope_by_field.get("coverage_scope_hex") or "") != expected_coverage_scope_id
    ):
        raise PTG2CodeDictError("PTG snapshot code dictionary scope disagrees with snapshot coverage_scope_id")
    if expected_code_count is not None and int(scope_by_field.get("code_count") or -1) != int(expected_code_count):
        raise PTG2CodeDictError("PTG snapshot code dictionary scope disagrees with sealed code_count")
    return True


def _null_safe_token_join_sql(left_alias: str, right_alias: str) -> str:
    """Build hash-joinable equality predicates matching NULL-distinct token text pairs."""

    left = _safe_sql_alias(left_alias)
    right = _safe_sql_alias(right_alias)
    return (
        f"({left}.reported_code_system IS NULL) = ({right}.reported_code_system IS NULL) "
        f"AND COALESCE({left}.reported_code_system, '') = COALESCE({right}.reported_code_system, '') "
        f"AND ({left}.reported_code IS NULL) = ({right}.reported_code IS NULL) "
        f"AND COALESCE({left}.reported_code, '') = COALESCE({right}.reported_code, '')"
    )


async def acquire_code_dict_upsert_lock(session: Any, *, quoted_schema: str) -> None:
    """Serialize concurrent code-dictionary writers per schema before taking the upsert snapshot."""

    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:lock_key, 0))"),
        {"lock_key": f"ptg2_code_dict_upsert:{quoted_schema}"},
    )


def _token_upsert_ctes_sql(token_relation: str) -> str:
    """Build CTEs that insert unseen (reported_code_system, reported_code) tokens without sequence burn."""

    existing_join = _null_safe_token_join_sql("existing_tok", "src")
    inserted_join = _null_safe_token_join_sql("ins_tok", "src")
    return f"""
        distinct_tokens AS (
            SELECT DISTINCT src.reported_code_system, src.reported_code
              FROM source_rows AS src
              LEFT JOIN {token_relation} AS existing_tok
                ON {existing_join}
             WHERE existing_tok.code_token_id IS NULL
        ),
        inserted_tokens AS (
            INSERT INTO {token_relation} (reported_code_system, reported_code)
            SELECT reported_code_system, reported_code
              FROM distinct_tokens
             ORDER BY reported_code_system NULLS FIRST, reported_code NULLS FIRST
            ON CONFLICT (reported_code_system, reported_code) DO NOTHING
            RETURNING code_token_id, reported_code_system, reported_code
        ),
        resolved_rows AS MATERIALIZED (
            SELECT src.code_key, src.rate_count, src.content_sha256,
                   COALESCE(ins_tok.code_token_id, existing_tok.code_token_id) AS code_token_id,
                   src.reported_code_system, src.reported_code, src.negotiation_arrangement,
                   src.billing_code_type_version, src.source_name, src.source_description
              FROM source_rows AS src
              LEFT JOIN inserted_tokens AS ins_tok
                ON {inserted_join}
              LEFT JOIN {token_relation} AS existing_tok
                ON {existing_join}
        )"""


def build_upsert_tokens_and_dict_sql(quoted_schema: str, source_cte_sql: str) -> str:
    """Build set-based idempotent SQL upserting tokens, dictionary tuples, and compact snapshot mappings."""

    token_rel = f"{quoted_schema}.{_quote_ident(PTG2_CODE_TOKEN_TABLE)}"
    dict_rel = f"{quoted_schema}.{_quote_ident(PTG2_CODE_DICT_TABLE)}"
    map_rel = f"{quoted_schema}.{_quote_ident(PTG2_SNAPSHOT_CODE_MAP_TABLE)}"
    token_ctes = _token_upsert_ctes_sql(token_rel)
    return f"""
        WITH source_rows AS MATERIALIZED ({source_cte_sql}),
        {token_ctes},
        inserted_dict AS (
            INSERT INTO {dict_rel} (
                content_sha256, code_token_id, reported_code_system, reported_code,
                negotiation_arrangement, billing_code_type_version, source_name, source_description
            )
            SELECT DISTINCT ON (res_row.content_sha256)
                   res_row.content_sha256, res_row.code_token_id,
                   res_row.reported_code_system, res_row.reported_code,
                   res_row.negotiation_arrangement, res_row.billing_code_type_version,
                   res_row.source_name, res_row.source_description
              FROM resolved_rows AS res_row
              LEFT JOIN {dict_rel} AS existing_dict
                ON existing_dict.content_sha256 = res_row.content_sha256
             WHERE existing_dict.code_dict_id IS NULL
             ORDER BY res_row.content_sha256
            ON CONFLICT (content_sha256) DO NOTHING
            RETURNING code_dict_id, content_sha256
        )
        INSERT INTO {map_rel} (snapshot_key, code_key, code_dict_id, rate_count, code_token_id)
        SELECT :snapshot_key, res_row.code_key,
               COALESCE(ins_dict.code_dict_id, existing_dict.code_dict_id),
               res_row.rate_count, res_row.code_token_id
          FROM resolved_rows AS res_row
          LEFT JOIN inserted_dict AS ins_dict ON ins_dict.content_sha256 = res_row.content_sha256
          LEFT JOIN {dict_rel} AS existing_dict ON existing_dict.content_sha256 = res_row.content_sha256
         ORDER BY res_row.code_key
        ON CONFLICT (snapshot_key, code_key) DO NOTHING
    """


async def publish_staged_codes_to_dict(
    session: Any,
    *,
    schema_name: str,
    stage_table_name: str,
    snapshot_key: int,
    coverage_scope_id: bytes,
    expected_code_count: int,
    expected_serving_rate_count: int,
    storage_mode: str,
) -> CodeDictPublishSummary:
    """Publish staged COPY rows into ptg2_code_token, ptg2_code_dict, and ptg2_snapshot_code_map."""

    quoted_schema = _quote_ident(schema_name)
    quoted_stage = _quote_ident(stage_table_name)
    sha_sql = sql_code_dict_content_sha256("stage")
    source_cte_sql = (
        f"SELECT stage.code_key, stage.rate_count, {sha_sql} AS content_sha256, "
        f"stage.reported_code_system, stage.reported_code, stage.negotiation_arrangement, "
        f"stage.billing_code_type_version, stage.source_name, stage.source_description "
        f"FROM {quoted_schema}.{quoted_stage} AS stage"
    )
    if expected_code_count > 0:
        await acquire_code_dict_upsert_lock(session, quoted_schema=quoted_schema)
        await session.execute(
            text(build_upsert_tokens_and_dict_sql(quoted_schema, source_cte_sql)),
            {"snapshot_key": int(snapshot_key)},
        )
    await session.execute(
        text(
            f"INSERT INTO {quoted_schema}.{_quote_ident(PTG2_SNAPSHOT_CODE_SCOPE_TABLE)} "
            "(snapshot_key, coverage_scope_id, code_count, serving_rate_count) "
            "VALUES (:snapshot_key, :coverage_scope_id, :code_count, :serving_rate_count) "
            "ON CONFLICT (snapshot_key) DO NOTHING"
        ),
        {
            "snapshot_key": int(snapshot_key),
            "coverage_scope_id": bytes(coverage_scope_id),
            "code_count": int(expected_code_count),
            "serving_rate_count": int(expected_serving_rate_count),
        },
    )
    return CodeDictPublishSummary(
        snapshot_key=int(snapshot_key),
        code_count=int(expected_code_count),
        serving_rate_count=int(expected_serving_rate_count),
        storage_mode=storage_mode,
    )


__all__ = [
    "CodeDictPublishSummary",
    "PTG2CodeDictError",
    "PTG2_CODE_DICT_ALL_TABLES",
    "PTG2_CODE_DICT_SNAPSHOT_TABLES",
    "PTG2_CODE_DICT_STORAGE_CONTRACT",
    "PTG2_CODE_DICT_TABLE",
    "PTG2_CODE_STORAGE_MODES",
    "PTG2_CODE_STORAGE_MODE_ENV",
    "PTG2_CODE_TOKEN_TABLE",
    "PTG2_SNAPSHOT_CODE_MAP_TABLE",
    "PTG2_SNAPSHOT_CODE_SCOPE_TABLE",
    "acquire_code_dict_upsert_lock",
    "build_upsert_tokens_and_dict_sql",
    "code_dict_content_sha256",
    "code_dict_serving_relation_sql",
    "has_code_dict_tables",
    "has_snapshot_code_dict_scope",
    "natural_lean_code_global_id_128",
    "publish_staged_codes_to_dict",
    "resolve_code_storage_mode",
    "resolve_shared_v3_code_relation",
    "row_to_dict",
    "sql_code_dict_content_sha256",
]
