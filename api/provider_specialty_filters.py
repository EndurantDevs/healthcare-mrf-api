# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

import asyncio
import difflib
import logging
import os
import re
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from functools import lru_cache
from typing import Any, Mapping

from api.provider_specialty_static import (
    _CLASSIFICATION_BASE_TAXONOMY_CODE_ALIASES,
    _SPECIALTY_CLASSIFICATION_ALIASES,
    _SPECIALTY_TAXONOMY_CODE_ALIASES,
    FAMILY_MEDICINE_TAXONOMY_CODES,
    ORTHOPAEDIC_SURGERY_TAXONOMY_CODES,
    PRIMARY_CARE_TAXONOMY_CODES,
)

logger = logging.getLogger(__name__)


PTG2_SCHEMA = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")


def _normalize_specialty_key(value: str) -> str:
    # Same normalization as the terminology_synonym term_key column, so alias
    # lookups here and DB rows seeded by process.terminology_synonyms agree.
    return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9]+", " ", value.lower())).strip()


def _specialty_key_variants(value: str) -> tuple[str, ...]:
    # NUCC spells families with "&" (normalizes to a dropped token) while
    # callers often write "and"; probe both shapes so "obstetrics & gynecology"
    # and "obstetrics and gynecology" resolve identically.
    key = _normalize_specialty_key(value)
    if not key:
        return ()
    without_and = " ".join(token for token in key.split() if token != "and")
    if without_and and without_and != key:
        return (key, without_and)
    return (key,)


class SpecialtyResolutionCache:
    """Term -> taxonomy-code-set index shared by all specialty-filter surfaces.

    Precedence (later overwrites earlier): NUCC-derived names (classification
    families, specializations, display names) < terminology_synonym rows
    (domain=provider_type) < the curated static dict above. The static tier is
    always present, so cold starts and DB-less tests behave like today.
    """

    # Cache entry: (all_codes, base_codes). base_codes backs
    # include_subspecialties=false — for NUCC classification families it holds
    # the specialization-empty rows, falling back to all_codes for families
    # with no base row (e.g. Radiology) so the flag never empties a result.
    _RETRY_AFTER_FAILURE_SECONDS = 120.0
    _SUGGESTION_CACHE_MAX = 2048

    def __init__(self, ttl_seconds: float = 900.0) -> None:
        self._ttl_seconds = ttl_seconds
        self._alias_codes: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {}
        self._alias_keys: tuple[str, ...] = ()
        self._suggestions_by_query: OrderedDict[tuple[str, int], tuple[str, ...]] = OrderedDict()
        self._loaded_at: float | None = None
        self._lock = asyncio.Lock()
        self.refresh_success_count: int = 0
        self.refresh_failure_count: int = 0
        self.privilege_denied_count: int = 0
        self._last_load_privilege_denied: bool = False
        self._rebuild_from_static()

    def _rebuild_from_static(
        self,
        dynamic_entries: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] | None = None,
    ) -> None:
        entries_by_variant: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = dict(dynamic_entries or {})
        for alias, codes in _SPECIALTY_TAXONOMY_CODE_ALIASES.items():
            for variant in _specialty_key_variants(alias):
                entries_by_variant[variant] = (codes, codes)
        self._alias_codes = entries_by_variant
        self._alias_keys = tuple(entries_by_variant)
        self._suggestions_by_query.clear()

    def lookup(self, term: str, include_subspecialties: bool = True) -> tuple[str, ...]:
        """Resolve a specialty term to taxonomy codes from the shared cache."""

        for variant in _specialty_key_variants(term):
            entry = self._alias_codes.get(variant)
            if entry:
                all_codes, base_codes = entry
                return all_codes if include_subspecialties else base_codes
        return ()

    def suggestions(self, term: str, count: int = 3) -> tuple[str, ...]:
        """Return close normalized specialty aliases for unresolved input."""

        key = _normalize_specialty_key(term)
        if not key:
            return ()
        cache_key = (key, count)
        cached = self._suggestions_by_query.get(cache_key)
        if cached is not None:
            self._suggestions_by_query.move_to_end(cache_key)
            return cached
        candidates = self._alias_keys if len(self._alias_keys) == len(self._alias_codes) else self._alias_codes.keys()
        suggested_aliases = tuple(difflib.get_close_matches(key, candidates, n=count, cutoff=0.75))
        self._suggestions_by_query[cache_key] = suggested_aliases
        if len(self._suggestions_by_query) > self._SUGGESTION_CACHE_MAX:
            self._suggestions_by_query.popitem(last=False)
        return suggested_aliases

    @property
    def is_stale(self) -> bool:
        """Return whether the cache should be refreshed from the DB."""

        return self._loaded_at is None or (time.monotonic() - self._loaded_at) >= self._ttl_seconds

    async def ensure(self, session) -> None:
        """Refresh the cache once per TTL, preserving the current tier on failures."""

        if not self.is_stale:
            return
        async with self._lock:
            if not self.is_stale:
                return
            self._last_load_privilege_denied = False
            try:
                in_transaction_fn = getattr(session, "in_transaction", None)
                is_in_transaction = bool(in_transaction_fn()) if callable(in_transaction_fn) else False
                if is_in_transaction and hasattr(session, "begin_nested"):
                    async with session.begin_nested():
                        dynamic_entries = await self._load_dynamic_entries(session)
                else:
                    dynamic_entries = await self._load_dynamic_entries(session)
            except Exception as error:
                from api.provider_specialty_cache_entries import is_privilege_denied_error

                self.refresh_failure_count += 1
                if is_privilege_denied_error(error):
                    self.privilege_denied_count += 1
                    logger.error(
                        "specialty_cache_refresh_privilege_denied: SQLSTATE 42501 while refreshing specialty cache; "
                        "keeping current tier",
                        exc_info=True,
                    )
                else:
                    logger.warning("specialty resolution cache refresh failed; keeping current tier", exc_info=True)
                # Retry well before the full TTL so one transient DB error does
                # not pin static-only resolution for 15 minutes.
                self._loaded_at = time.monotonic() - self._ttl_seconds + self._RETRY_AFTER_FAILURE_SECONDS
                return
            self._rebuild_from_static(dynamic_entries)
            if self._last_load_privilege_denied:
                self.privilege_denied_count += 1
                self._loaded_at = time.monotonic() - self._ttl_seconds + self._RETRY_AFTER_FAILURE_SECONDS
                return
            self.refresh_success_count += 1
            self._loaded_at = time.monotonic()

    async def _load_dynamic_entries(self, session) -> dict[str, tuple[tuple[str, ...], tuple[str, ...]]]:
        """Load DB-backed NUCC and synonym specialty aliases."""

        from api.provider_specialty_cache_entries import load_dynamic_specialty_entries_by_variant

        def _mark_privilege_denied() -> None:
            self._last_load_privilege_denied = True

        return await load_dynamic_specialty_entries_by_variant(
            session,
            _specialty_key_variants,
            on_synonym_privilege_denied=_mark_privilege_denied,
        )


_SPECIALTY_RESOLUTION_CACHE = SpecialtyResolutionCache()


async def ensure_specialty_resolution_cache(session) -> None:
    """Refresh the shared specialty cache from the DB when stale (lazy, TTL)."""
    await _SPECIALTY_RESOLUTION_CACHE.ensure(session)


def specialty_resolution_cache() -> SpecialtyResolutionCache:
    """Return the process-wide provider specialty resolution cache."""

    return _SPECIALTY_RESOLUTION_CACHE


class DynamicSpecialtyResolutionError(RuntimeError):
    """PostgreSQL could not resolve a PTG specialty request deterministically."""


_NORMALIZED_SPECIALTY_CLASSIFICATION_ALIASES: dict[str, str] = {
    variant: classification
    for alias, classification in _SPECIALTY_CLASSIFICATION_ALIASES.items()
    for variant in _specialty_key_variants(alias)
}


def _is_normalized_boolean(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    return str(value or "").strip().lower() in {"1", "true", "yes", "on"}


def _normalize_taxonomy_codes(value: Any) -> tuple[str, ...]:
    if value is None:
        return ()
    if isinstance(value, str):
        raw_items = value.replace(";", ",").split(",")
    elif isinstance(value, (list, tuple, set)):
        raw_items = value
    else:
        raw_items = [value]
    codes: list[str] = []
    seen_codes: set[str] = set()
    for item in raw_items:
        code = str(item or "").strip().upper()
        if not code or code in seen_codes:
            continue
        seen_codes.add(code)
        codes.append(code)
    return tuple(codes)


@dataclass(frozen=True)
class ProviderSpecialtyFilter:
    specialty: str | None = None
    classification: str | None = None
    taxonomy_codes: tuple[str, ...] = ()
    include_subspecialties: bool = False
    primary_only: bool = True
    use_classification_predicate: bool = True
    unresolved_specialty: str | None = None
    suggested_specialties: tuple[str, ...] = field(default=())

    @property
    def is_active(self) -> bool:
        """Return whether any specialty constraint is active."""
        return bool(self.classification or self.taxonomy_codes)

    active = is_active

    def response_payload(self) -> dict[str, Any] | None:
        """Build the public response representation for this filter."""
        if not self.is_active:
            return None
        payload: dict[str, Any] = {
            "primary_only": self.primary_only,
            "include_subspecialties": self.include_subspecialties,
        }
        if self.specialty:
            payload["specialty"] = self.specialty
        if self.classification:
            payload["classification"] = self.classification
        if self.taxonomy_codes:
            payload["taxonomy_code_set"] = list(self.taxonomy_codes)
        return payload


def _static_specialty_lookup(term: str, include_subspecialties: bool = True) -> tuple[str, ...]:
    for variant in _specialty_key_variants(term):
        codes = _SPECIALTY_TAXONOMY_CODE_ALIASES.get(variant)
        if codes:
            return codes
    return ()


_STATIC_ALIAS_KEYS: tuple[str, ...] = tuple(_SPECIALTY_TAXONOMY_CODE_ALIASES)


@lru_cache(maxsize=2048)
def _cached_static_specialty_suggestions(key: str, count: int) -> tuple[str, ...]:
    return tuple(difflib.get_close_matches(key, _STATIC_ALIAS_KEYS, n=count, cutoff=0.75))


def _static_specialty_suggestions(term: str, count: int = 3) -> tuple[str, ...]:
    key = _normalize_specialty_key(term)
    if not key:
        return ()
    if len(_SPECIALTY_TAXONOMY_CODE_ALIASES) == len(_STATIC_ALIAS_KEYS):
        return _cached_static_specialty_suggestions(key, count)
    return tuple(difflib.get_close_matches(key, _SPECIALTY_TAXONOMY_CODE_ALIASES.keys(), n=count, cutoff=0.75))


def _resolve_provider_specialty_filter(
    args: Mapping[str, Any],
    *,
    specialty_lookup,
    specialty_suggestions,
) -> ProviderSpecialtyFilter:
    specialty = str(args.get("specialty") or "").strip()
    classification = str(args.get("classification") or "").strip()
    taxonomy_codes = _normalize_taxonomy_codes(args.get("taxonomy_codes"))
    include_subspecialties = _is_normalized_boolean(args.get("include_subspecialties"))
    is_primary_only = True
    if args.get("primary_only") not in (None, ""):
        is_primary_only = _is_normalized_boolean(args.get("primary_only"))

    key = _normalize_specialty_key(specialty)
    if not taxonomy_codes and specialty:
        taxonomy_codes = specialty_lookup(specialty, include_subspecialties)
    if not classification and key in _NORMALIZED_SPECIALTY_CLASSIFICATION_ALIASES:
        classification = _NORMALIZED_SPECIALTY_CLASSIFICATION_ALIASES[key]
    unresolved_specialty: str | None = None
    suggested_specialties: tuple[str, ...] = ()
    if specialty and not taxonomy_codes and not classification:
        # No alias, terminology, or NUCC-name match. Deliberately do NOT guess a
        # classification predicate here: an arbitrary string as classification
        # silently returns empty provider lists on every surface. Callers see
        # unresolved_specialty and decide (guard: informative 400; list
        # endpoints: warn and skip the filter).
        unresolved_specialty = specialty
        suggested_specialties = specialty_suggestions(specialty)
    use_classification_predicate = True
    classification_key = classification.lower()
    if (
        classification_key
        and not taxonomy_codes
        and not include_subspecialties
        and classification_key in _CLASSIFICATION_BASE_TAXONOMY_CODE_ALIASES
    ):
        taxonomy_codes = _CLASSIFICATION_BASE_TAXONOMY_CODE_ALIASES[classification_key]
        use_classification_predicate = False

    return ProviderSpecialtyFilter(
        specialty=specialty or None,
        classification=classification or None,
        taxonomy_codes=taxonomy_codes,
        include_subspecialties=include_subspecialties,
        primary_only=is_primary_only,
        use_classification_predicate=use_classification_predicate,
        unresolved_specialty=unresolved_specialty,
        suggested_specialties=suggested_specialties,
    )


def resolve_provider_specialty_filter(args: Mapping[str, Any]) -> ProviderSpecialtyFilter:
    """Resolve a specialty using the legacy process-global cache.

    Claims and NPI surfaces retain this compatibility path.  PTG handlers use
    ``resolve_ptg_provider_specialty_filter`` so each dynamic alias is read
    from PostgreSQL for that request.
    """

    return _resolve_provider_specialty_filter(
        args,
        specialty_lookup=_SPECIALTY_RESOLUTION_CACHE.lookup,
        specialty_suggestions=_SPECIALTY_RESOLUTION_CACHE.suggestions,
    )


async def resolve_ptg_provider_specialty_filter(session, args: Mapping[str, Any]) -> ProviderSpecialtyFilter:
    """Resolve a PTG specialty without filesystem or process-global state."""

    resolved = _resolve_provider_specialty_filter(
        args,
        specialty_lookup=_static_specialty_lookup,
        specialty_suggestions=_static_specialty_suggestions,
    )
    if resolved.is_active or not resolved.specialty or _normalize_taxonomy_codes(args.get("taxonomy_codes")):
        return resolved

    try:
        from api.provider_specialty_cache_entries import load_dynamic_specialty_entry

        entry = await load_dynamic_specialty_entry(session, _specialty_key_variants, resolved.specialty)
    except Exception as exc:
        raise DynamicSpecialtyResolutionError(
            "Specialty resolution is unavailable; the request was not run without its specialty filter."
        ) from exc
    if entry is None:
        return resolved

    all_codes, base_codes = entry
    selected_codes = all_codes if resolved.include_subspecialties else base_codes
    return _resolve_provider_specialty_filter(
        {**args, "taxonomy_codes": selected_codes},
        specialty_lookup=_static_specialty_lookup,
        specialty_suggestions=_static_specialty_suggestions,
    )


def provider_specialty_taxonomy_semijoin_sql(
    params: dict[str, Any],
    param_prefix: str,
    specialty_filter: ProviderSpecialtyFilter,
    *,
    schema: str = PTG2_SCHEMA,
    nt_alias: str | None = None,
    nucc_alias: str | None = None,
) -> str:
    """Uncorrelated ``SELECT npi FROM npi_taxonomy`` subquery for ``<npi> IN (...)``.

    Same row-level semantics as provider_specialty_taxonomy_exists_sql, but shaped
    so Postgres resolves the matching-NPI set ONCE (driving the
    (healthcare_provider_taxonomy_code, npi) index) and semi-joins it, instead of
    re-probing npi_taxonomy per outer row. Use this when the outer row source is
    unbounded — e.g. a whole group-plan network member table, where the correlated
    EXISTS form degraded to one index probe per member row.
    """
    if not specialty_filter.is_active:
        return ""

    nt = nt_alias or f"{param_prefix}_nt"
    nucc = nucc_alias or f"{param_prefix}_nucc"
    clauses: list[str] = []
    joins = ""

    if specialty_filter.primary_only:
        clauses.append(f"{nt}.healthcare_provider_primary_taxonomy_switch IN ('Y', 'y')")

    if specialty_filter.taxonomy_codes:
        code_placeholders: list[str] = []
        for idx, code in enumerate(specialty_filter.taxonomy_codes):
            key = f"{param_prefix}_taxonomy_code_{idx}"
            # Same sargability contract as the EXISTS builder: uppercase the
            # parameter, never wrap the indexed column.
            params[key] = str(code or "").upper()
            code_placeholders.append(f":{key}")
        clauses.append(f"{nt}.healthcare_provider_taxonomy_code IN ({', '.join(code_placeholders)})")

    if specialty_filter.classification and specialty_filter.use_classification_predicate:
        classification_key = f"{param_prefix}_classification"
        params[classification_key] = specialty_filter.classification
        joins = f"\n                    JOIN {schema}.nucc_taxonomy {nucc} ON {nucc}.code = {nt}.healthcare_provider_taxonomy_code"
        clauses.append(f"LOWER(COALESCE({nucc}.classification, '')) = LOWER(:{classification_key})")
        if not specialty_filter.include_subspecialties:
            clauses.append(f"NULLIF(BTRIM(COALESCE({nucc}.specialization, '')), '') IS NULL")

    where = "\n                      AND ".join(clauses)
    return f"""SELECT {nt}.npi
                    FROM {schema}.npi_taxonomy {nt}{joins}
                    WHERE {where}"""


def provider_specialty_taxonomy_exists_sql(
    npi_sql: str,
    params: dict[str, Any],
    param_prefix: str,
    specialty_filter: ProviderSpecialtyFilter,
    *,
    schema: str = PTG2_SCHEMA,
    nt_alias: str | None = None,
    nucc_alias: str | None = None,
) -> str:
    """Build a correlated taxonomy predicate for a specialty filter."""
    if not specialty_filter.is_active:
        return ""

    nt = nt_alias or f"{param_prefix}_nt"
    nucc = nucc_alias or f"{param_prefix}_nucc"
    clauses = [f"{nt}.npi = {npi_sql}"]
    joins = ""

    if specialty_filter.primary_only:
        clauses.append(f"UPPER(COALESCE({nt}.healthcare_provider_primary_taxonomy_switch, '')) = 'Y'")

    if specialty_filter.taxonomy_codes:
        code_placeholders: list[str] = []
        for idx, code in enumerate(specialty_filter.taxonomy_codes):
            key = f"{param_prefix}_taxonomy_code_{idx}"
            # Stored NUCC codes are canonically uppercase (verified: zero
            # mixed-case rows on dev); normalize the parameter instead of
            # wrapping the column in UPPER(), which defeats the
            # (taxonomy_code, npi) index and forces a 12M-row scan.
            params[key] = str(code or "").upper()
            code_placeholders.append(f":{key}")
        clauses.append(f"{nt}.healthcare_provider_taxonomy_code IN ({', '.join(code_placeholders)})")

    if specialty_filter.classification and specialty_filter.use_classification_predicate:
        classification_key = f"{param_prefix}_classification"
        params[classification_key] = specialty_filter.classification
        joins = f"\n                    JOIN {schema}.nucc_taxonomy {nucc} ON {nucc}.code = {nt}.healthcare_provider_taxonomy_code"
        clauses.append(f"LOWER(COALESCE({nucc}.classification, '')) = LOWER(:{classification_key})")
        if not specialty_filter.include_subspecialties:
            clauses.append(f"NULLIF(BTRIM(COALESCE({nucc}.specialization, '')), '') IS NULL")

    where = "\n                      AND ".join(clauses)
    return f"""EXISTS (
                    SELECT 1
                    FROM {schema}.npi_taxonomy {nt}{joins}
                    WHERE {where}
                )"""
