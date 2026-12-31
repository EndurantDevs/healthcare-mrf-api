# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Canonical target PostgreSQL schema resolution shared across DB models and runtime."""

from __future__ import annotations

import os
import re

DEFAULT_TARGET_SCHEMA = "mrf"
_SCHEMA_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")


def validate_schema_identifier(
    schema: str,
    *,
    error_message: str = "Schema identifier is invalid",
) -> str:
    """Validate that a PostgreSQL schema name matches the safe unquoted identifier contract."""
    if type(schema) is not str or _SCHEMA_IDENTIFIER_RE.fullmatch(schema) is None:
        raise ValueError(error_message)
    return schema


def resolve_target_schema(
    default: str = DEFAULT_TARGET_SCHEMA,
    *,
    env_var: str | None = None,
    use_legacy_env: bool = True,
    should_check_mismatch: bool = True,
    mismatch_message: str = "DB_SCHEMA and HLTHPRT_DB_SCHEMA must match",
) -> str:
    """Resolve the target PostgreSQL schema from HLTHPRT_DB_SCHEMA and legacy DB_SCHEMA."""
    if env_var:
        dedicated = os.getenv(env_var)
        if dedicated:
            return dedicated
    runtime_schema = os.getenv("HLTHPRT_DB_SCHEMA")
    legacy_schema = os.getenv("DB_SCHEMA") if use_legacy_env else None
    if should_check_mismatch and runtime_schema and legacy_schema and runtime_schema != legacy_schema:
        raise RuntimeError(mismatch_message)
    return runtime_schema or legacy_schema or default
