# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL template loading and rendering helpers for unified entity address pipelines."""

from __future__ import annotations

import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

ENTITY_ADDRESS_SQL_DIR = Path(__file__).resolve().parents[1] / "sql"
_PLACEHOLDER_PATTERN = re.compile(r"\{\{([^}]*)\}\}")
_VALID_TOKEN_NAME_PATTERN = re.compile(r"^[A-Z][A-Z0-9_]*$")

__all__ = (
    "ENTITY_ADDRESS_SQL_DIR",
    "entity_address_sql_template_paths",
    "load_entity_address_sql_template",
    "render_entity_address_sql",
)


def entity_address_sql_template_paths() -> tuple[Path, ...]:
    """Return all tracked entity-address SQL template paths in deterministic order."""
    return tuple(sorted(ENTITY_ADDRESS_SQL_DIR.glob("entity_address_*.sql")))


def load_entity_address_sql_template(filename: str) -> str:
    """Load one entity-address SQL template directly from process/sql/."""
    return (ENTITY_ADDRESS_SQL_DIR / filename).read_text(encoding="utf-8")


def render_entity_address_sql(
    filename: str,
    replacements_by_token: Mapping[str, Any],
) -> str:
    """Substitute explicit {{TOKEN}} placeholders in one pass without re-scanning values."""
    template_sql = load_entity_address_sql_template(filename)
    template_tokens: set[str] = set()
    for match in _PLACEHOLDER_PATTERN.finditer(template_sql):
        token_name = match.group(1)
        if not _VALID_TOKEN_NAME_PATTERN.fullmatch(token_name):
            raise RuntimeError(f"entity_address_sql_token_invalid:{filename}:{token_name}")
        template_tokens.add(token_name)

    extra_tokens = sorted(set(replacements_by_token) - template_tokens)
    if extra_tokens:
        raise RuntimeError(f"entity_address_sql_token_missing:{filename}:{extra_tokens[0]}")

    unresolved_tokens = sorted(template_tokens - set(replacements_by_token))
    if unresolved_tokens:
        raise RuntimeError(f"entity_address_sql_tokens_unresolved:{filename}:" + ",".join(unresolved_tokens))

    return _PLACEHOLDER_PATTERN.sub(lambda match: str(replacements_by_token[match.group(1)]), template_sql)
