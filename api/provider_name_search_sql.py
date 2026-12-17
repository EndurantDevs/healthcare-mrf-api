# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Tokenized, wildcard-safe provider name search SQL predicates and query validation."""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Any

import sanic

NAME_LIKE_TEMPLATE = (
    "LOWER("
    "COALESCE({alias}provider_first_name,'') || ' ' || "
    "COALESCE({alias}provider_last_name,'') || ' ' || "
    "COALESCE({alias}provider_organization_name,'') || ' ' || "
    "COALESCE({alias}provider_other_organization_name,'') || ' ' || "
    "COALESCE({alias}do_business_as_text,'')"
    ")"
)

ORGANIZATION_LIKE_TEMPLATE = (
    "LOWER("
    "COALESCE({alias}provider_organization_name,'') || ' ' || "
    "COALESCE({alias}provider_other_organization_name,'') || ' ' || "
    "COALESCE({alias}do_business_as_text,'')"
    ")"
)


def _alias_prefix(alias: str) -> str:
    return alias if not alias or alias.endswith(".") else f"{alias}."


def name_like_clause(alias: str = "", param: str = "name_like") -> str:
    """Return a single full-name LIKE predicate referencing a named bind parameter."""

    expr = NAME_LIKE_TEMPLATE.format(alias=_alias_prefix(alias))
    param_ref = param if param.startswith(":") else f":{param}"
    return f"({expr} LIKE {param_ref})"


def name_search_tokens(raw_text: Any) -> tuple[str, ...]:
    """Return stable lowercased alphanumeric terms for order-insensitive name matching."""

    return tuple(
        dict.fromkeys(token.lower() for token in re.findall(r"[^\W_]+", str(raw_text or ""), flags=re.UNICODE) if token)
    )


def validate_name_query_tokens(raw_text: Any, param_name: str = "q") -> tuple[str, ...]:
    """Require at least one alphanumeric term of at least two characters in a supplied name query."""

    tokens = name_search_tokens(raw_text)
    if not any(len(token) >= 2 for token in tokens):
        raise sanic.exceptions.InvalidUsage(
            f"{param_name} must contain at least one alphanumeric term of at least 2 characters"
        )
    return tokens


def nearby_name_filter_clause(alias: str, raw_query: str, base_param: str = "q") -> tuple[str, dict[str, str], bool]:
    """Build tokenized, wildcard-safe name predicates and trigram eligibility for nearby search."""

    tokens = validate_name_query_tokens(raw_query, "q")
    expr = NAME_LIKE_TEMPLATE.format(alias=_alias_prefix(alias))
    token_clauses: list[str] = []
    parameter_map: dict[str, str] = {}
    for token_index, token in enumerate(tokens):
        param_name = base_param if len(tokens) == 1 else f"{base_param}_{token_index}"
        if len(token) == 1:
            token_clauses.append(f"(' ' || {expr} LIKE :{param_name})")
            parameter_map[param_name] = f"% {token}%"
        else:
            token_clauses.append(f"({expr} LIKE :{param_name})")
            parameter_map[param_name] = f"%{token}%"
    predicate = token_clauses[0] if len(token_clauses) == 1 else f"({' AND '.join(token_clauses)})"
    has_trigram = any(len(token) >= 3 for token in tokens)
    return f"\n            AND {predicate}", parameter_map, has_trigram


def _indexed_token_clause(
    token: str,
    param_like: str,
    indexed_like_expressions: tuple[str, ...],
    full_name_expr: str,
    parameter_map: dict[str, str],
    *,
    enable_trgm_fuzzy: bool,
) -> str:
    if len(token) == 1:
        parameter_map[param_like] = f"% {token}%"
        clauses = " OR ".join(f"(' ' || {expr} LIKE :{param_like})" for expr in indexed_like_expressions)
        return f"({clauses})"
    parameter_map[param_like] = f"%{token}%"
    clauses = " OR ".join(f"({expr} LIKE :{param_like})" for expr in indexed_like_expressions)
    if enable_trgm_fuzzy:
        param_fuzzy = f"{param_like}_fuzzy"
        parameter_map[param_fuzzy] = token
        return f"(({clauses}) OR ({full_name_expr} % :{param_fuzzy}))"
    return f"({clauses})"


def names_like_filter_clause(
    alias: str,
    names: Sequence[str],
    base_param: str = "name_like",
    *,
    enable_trgm_fuzzy: bool = False,
) -> tuple[str, dict[str, str]]:
    """Build tokenized, wildcard-safe indexed name LIKE predicates for provider list queries."""

    if not names:
        return "", {}
    prefix = _alias_prefix(alias)
    full_name_expr = NAME_LIKE_TEMPLATE.format(alias=prefix)
    indexed_like_expressions = (
        f"LOWER(COALESCE({prefix}provider_first_name, ''))",
        f"LOWER(COALESCE({prefix}provider_last_name, ''))",
        ORGANIZATION_LIKE_TEMPLATE.format(alias=prefix),
    )
    clauses: list[str] = []
    parameter_map: dict[str, str] = {}
    for idx, name in enumerate(names):
        tokens = name_search_tokens(name)
        if not tokens:
            continue
        token_clauses = [
            _indexed_token_clause(
                token,
                f"{base_param}_{idx}" if len(tokens) == 1 else f"{base_param}_{idx}_{token_index}",
                indexed_like_expressions,
                full_name_expr,
                parameter_map,
                enable_trgm_fuzzy=enable_trgm_fuzzy,
            )
            for token_index, token in enumerate(tokens)
        ]
        clauses.append(f"({' AND '.join(token_clauses)})")
    if not clauses:
        return "FALSE", {}
    joined = " OR ".join(clauses)
    return f"({joined})", parameter_map
