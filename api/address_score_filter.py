# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Filter unified and projected addresses by calibrated V5 ``address_score`` (0..100).

Default threshold is ``45`` (configurable via ``HLTHPRT_DEFAULT_MIN_ADDRESS_SCORE``).
Clients override on any request with ``?min_address_score=0`` (raw unfiltered),
``10`` (high recall), ``85`` (strict), or any integer in ``0..100``.

Generation-level rollout guard: when serving an older projection that does not yet
carry a materialized score column (or rows whose score is NULL while no explicit
threshold was requested), default filtering degrades to a no-op so deployments never
experience an empty-response cliff before the first V5-scored generation is swapped in.
On scored projections the SQL predicate is strictly ``alias.col >= N`` (no OR IS NULL)
so PostgreSQL uses the partial GiST index ``WHERE address_score >= 45``.
"""

from __future__ import annotations

import os
from collections.abc import Mapping, Sequence
from typing import Any

from sanic.exceptions import InvalidUsage
from sqlalchemy import SmallInteger, false, literal_column, true

ADDRESS_SCORE_FILTER_HEADER = "X-HealthPorta-Address-Score-Filter"
ADDRESS_SCORE_FILTER_CONTRACT = "v1"

DEFAULT_MIN_ADDRESS_SCORE = 45
DEFAULT_HYBRID_FALLBACK_SCORE = 20
DEFAULT_MIN_ADDRESS_SCORE_ENV = "HLTHPRT_DEFAULT_MIN_ADDRESS_SCORE"
DEFAULT_HYBRID_FALLBACK_SCORE_ENV = "HLTHPRT_DEFAULT_HYBRID_FALLBACK_SCORE"
MAX_ADDRESS_SCORE = 100


def default_min_address_score() -> int:
    """Return configured default ``min_address_score`` (45 when unset)."""
    raw = os.getenv(DEFAULT_MIN_ADDRESS_SCORE_ENV)
    if raw is None or not raw.strip():
        return DEFAULT_MIN_ADDRESS_SCORE
    try:
        value = int(raw.strip())
    except ValueError:
        return DEFAULT_MIN_ADDRESS_SCORE
    return max(0, min(MAX_ADDRESS_SCORE, value))


def default_hybrid_fallback_score() -> int:
    """Return fallback floor (20 when unset) applied only when default mode is empty."""
    raw = os.getenv(DEFAULT_HYBRID_FALLBACK_SCORE_ENV)
    if raw is None or not raw.strip():
        return DEFAULT_HYBRID_FALLBACK_SCORE
    try:
        value = int(raw.strip())
    except ValueError:
        return DEFAULT_HYBRID_FALLBACK_SCORE
    return max(0, min(MAX_ADDRESS_SCORE, value))


def acknowledge_address_score_filter(request: Any, response: Any) -> None:
    """Confirm negotiated ``min_address_score`` contract during rolling releases."""
    response.headers.popall(ADDRESS_SCORE_FILTER_HEADER, None)
    if 200 <= response.status < 300 and request.headers.get_all(ADDRESS_SCORE_FILTER_HEADER) == [
        ADDRESS_SCORE_FILTER_CONTRACT
    ]:
        response.headers[ADDRESS_SCORE_FILTER_HEADER] = ADDRESS_SCORE_FILTER_CONTRACT


def parse_min_address_score_with_flag(
    args: Mapping[str, Any],
    *,
    use_default: bool = True,
) -> tuple[int, bool]:
    """Return ``(minimum_score, was_explicit)`` validated in ``0..100``."""
    name = "min_address_score"
    missing = object()
    value = args.get(name, missing)
    if value is missing or value == "":
        return (default_min_address_score() if use_default else 0), False
    if hasattr(args, "getlist") and len(args.getlist(name)) != 1:
        raise InvalidUsage(f"{name} must be supplied once")
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            return (default_min_address_score() if use_default else 0), False
        if stripped.isascii() and stripped.isdecimal() and len(stripped) <= 4:
            value = int(stripped)
    if type(value) is not int or not 0 <= value <= MAX_ADDRESS_SCORE:
        raise InvalidUsage(f"{name} must be an integer between 0 and {MAX_ADDRESS_SCORE}")
    return value, True


def parse_min_address_score(args: Mapping[str, Any], *, use_default: bool = True) -> int:
    """Return validated ``min_address_score`` in ``0..100``."""
    minimum, _explicit = parse_min_address_score_with_flag(args, use_default=use_default)
    return minimum


def is_strict_address_score(args: Mapping[str, Any]) -> bool:
    """Return True when caller disables omitted-default hybrid fallback."""
    raw = args.get("strict_address_score")
    if raw is None:
        return False
    return str(raw).strip().lower() in {"1", "true", "yes", "on"}


def address_score_filter_sql(
    alias: str,
    minimum: int,
    *,
    score_column: str = "confidence_score",
    has_score_column: bool = True,
    explicit: bool = False,
    allow_null: bool = False,
    suppress_index: bool = False,
) -> str:
    """Emit a pure sargable range predicate eligible for partial GiST / B-tree indexes.

    When ``suppress_index`` is True (for unified queries already driven by a selective
    location/contact/identity index), wraps ``score_column`` in ``+ 0`` so PostgreSQL
    filters score on the fetched heap rows instead of executing a multi-million-row
    ``BitmapAnd`` against the standalone ``confidence_score`` B-tree index.
    """
    validated = parse_min_address_score({"min_address_score": minimum}, use_default=False)
    if not validated:
        return "TRUE"
    if not has_score_column:
        return "FALSE" if explicit else "TRUE"
    score_expr = f"({alias}.{score_column} + 0)" if suppress_index else f"{alias}.{score_column}"
    if allow_null and not explicit:
        return f"({score_expr} IS NULL OR {score_expr} >= {validated})"
    return f"{score_expr} >= {validated}"


def network_geo_score_filter_sql(
    alias: str,
    minimum: int,
    network_ids: Sequence[int] | None = None,
    *,
    has_network_scores: bool = True,
    has_confidence_score: bool = True,
    explicit: bool = False,
) -> str:
    """Emit upper-bound indexed predicate plus exact per-network LOO score check.

    ``max_network_score >= N`` hits the partial GiST index
    ``network_geo_search_gn_def45`` (for ``N >= 45``) and covering index
    ``INCLUDE (max_network_score)`` (for all other thresholds). When specific
    ``network_ids`` are supplied, the parallel ``network_scores smallint[]``
    entry aligned with ``canonical_network_ids`` enforces exact LOO scoring.
    """
    validated = parse_min_address_score({"min_address_score": minimum}, use_default=False)
    if not validated:
        return "TRUE"
    if has_network_scores:
        upper = f"{alias}.max_network_score >= {validated}"
        ids = [int(nid) for nid in (network_ids or ()) if int(nid) > 0]
        if not ids:
            return upper
        checks = " OR ".join(
            f"COALESCE({alias}.network_scores[public.idx({alias}.canonical_network_ids, {nid})], -1) >= {validated}"
            for nid in ids
        )
        return f"({upper} AND ({checks}))"
    if has_confidence_score:
        return f"{alias}.confidence_score >= {validated}"
    return "FALSE" if explicit else "TRUE"


def address_score_filter(
    table: Any,
    minimum: int,
    *,
    explicit: bool = False,
    column_name: str = "confidence_score",
    allow_null: bool = False,
):
    """SQLAlchemy expression mirroring :func:`address_score_filter_sql`."""
    validated = parse_min_address_score({"min_address_score": minimum}, use_default=False)
    if not validated:
        return true()
    if column_name not in table.c:
        return false() if explicit else true()
    column_expr = table.c[column_name]
    minimum_literal = literal_column(str(validated), type_=SmallInteger())
    if allow_null and not explicit:
        return column_expr.is_(None) | (column_expr >= minimum_literal)
    return column_expr >= minimum_literal


def extract_address_score(address: Mapping[str, Any]) -> int | None:
    """Read integer ``address_score`` (falling back to ``confidence_score``)."""
    raw = address.get("address_score")
    if raw is None:
        raw = address.get("confidence_score")
    if raw is None or isinstance(raw, bool):
        return None
    try:
        return int(round(float(raw)))
    except TypeError, ValueError:
        return None


def filter_address_score_list(
    addresses: Sequence[dict[str, Any]],
    minimum: int,
    *,
    explicit: bool = False,
    fallback_floor: int | None = None,
    strict: bool = False,
) -> list[dict[str, Any]]:
    """Filter one NPI's address list, preserving legacy unscored rows during default rollout."""
    validated = parse_min_address_score({"min_address_score": minimum}, use_default=False)
    if not validated or not addresses:
        return list(addresses)
    scored_pairs = [(addr, extract_address_score(addr)) for addr in addresses]
    if not explicit and all(score is None for _, score in scored_pairs):
        return list(addresses)
    kept_items = [addr for addr, score in scored_pairs if score is not None and score >= validated]
    if kept_items or explicit or strict:
        return kept_items
    floor = default_hybrid_fallback_score() if fallback_floor is None else max(0, int(fallback_floor))
    if floor <= 0 or floor >= validated:
        return kept_items
    return [addr for addr, score in scored_pairs if score is not None and score >= floor]


def filter_address_score_rows(
    addresses_by_npi: Mapping[Any, Sequence[dict[str, Any]]],
    minimum: int,
    *,
    explicit: bool = False,
    fallback_floor: int | None = None,
    strict: bool = False,
    member_npis: set[Any] | None = None,
) -> dict[Any, list[dict[str, Any]]]:
    """Filter per-NPI address rows, recording membership only when filtering actually activates."""
    validated = parse_min_address_score({"min_address_score": minimum}, use_default=False)
    if not validated:
        return {npi: list(addresses) for npi, addresses in addresses_by_npi.items()}
    filtered_by_key: dict[Any, list[dict[str, Any]]] = {}
    for npi, addresses in addresses_by_npi.items():
        kept_items = filter_address_score_list(
            addresses,
            validated,
            explicit=explicit,
            fallback_floor=fallback_floor,
            strict=strict,
        )
        if member_npis is not None and addresses and (explicit or len(kept_items) < len(addresses)):
            member_npis.add(npi)
        filtered_by_key[npi] = kept_items
    return filtered_by_key
