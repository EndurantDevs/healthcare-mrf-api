# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Factorized plan-release card candidate selection and completion."""

from __future__ import annotations

import json
import re
from collections.abc import (
    Mapping,
    Sequence,
)
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from sqlalchemy import text

from api.address_source_filter import parse_min_address_sources
from api.network_address_scope import (
    current_network_address_scope,
    scoped_address_parameters,
)
from api.plan_pricing_projection import (
    PlanPricingProjectionUnavailable,
    PlanPricingProjectionUnsupported,
)
from api.plan_pricing_projection_contract import (
    FACTOR_CONTRACT,
    wire_projection_contract,
)
from api.plan_pricing_projection_contract import FACTORIZED_PROJECTION_CONTRACTS as PLAN_PRICING_FACTORIZED_CONTRACTS
from api.plan_pricing_projection_contract import projection_code_identity as _plan_pricing_projection_code_identity
from api.plan_pricing_projection_contract import table as _plan_pricing_projection_table
from api.plan_pricing_projection_read import (
    _FACTORIZED_CARD_CANDIDATE_SQL,
    _FACTORIZED_CARD_COMPLETION_SQL,
    _factorized_card_binding_parameter,
)
from api.plan_pricing_projection_read import _projection_query as _plan_pricing_projection_query
from api.plan_pricing_projection_read import geo_cells as _plan_pricing_projection_geo_cells
from api.plan_release_serving import (
    PlanReleaseServingSelection,
    PlanReleaseSnapshotBinding,
    _plan_release_no_match_query,
    annotate_plan_release_response,
)
from api.pricing_address_source_filter import (
    qualifying_cell_sql,
    qualifying_compact_offices,
    session_frozen_taxonomy,
)
from api.provider_service_source_policy import admitted_plan_release_bindings
from api.ptg2_online_work import PTG2OnlineWorkBudgetExceeded
from api.ptg2_response import (
    _coerce_numeric_rate,
    _is_request_flag_enabled,
)
from api.ptg_serving.address.corroboration import _inferred_provider_taxonomy_rule
from api.ptg_serving.address.models import (
    PTG2_MODE_EXACT_SOURCE,
    normalize_ptg2_mode,
)
from api.ptg_serving.compat import serving_override
from api.ptg_serving.hydration.enrichment import (
    _is_cost_order_descending,
    _ptg2_manifest_location_match_limit,
)
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


@dataclass(frozen=True)
class _FactorizedCardCandidateSelection:
    """One bounded, globally ordered provider candidate proof."""

    minimum_rate_by_npi: Mapping[int, Decimal]
    total_lower_bound: int
    total_is_exact: bool


@dataclass(frozen=True)
class _FactorizedFrozenProviderCell:
    """One nearest immutable provider cell selected for a release."""

    npi: int
    geo_cell: str
    fragment: Mapping[str, Any]


_FACTORIZED_CARD_MAX_WINDOW = 200


_FACTORIZED_CARD_PROVIDER_SET_LIMIT = 65_536


_FACTORIZED_CARD_MEMBERSHIP_LIMIT = 65_536


_FACTORIZED_CARD_RATE_VALUE_LIMIT = 1_048_576


_FACTORIZED_CARD_PROVIDER_FIELDS = (
    "npi",
    "provider_name",
    "entity_type_code",
    "credential",
    "taxonomy_code",
    "primary_specialty",
    "classification",
    "city",
    "state",
    "zip5",
)


def _uses_factorized_release_cards(
    args: Mapping[str, Any],
    pagination: Any,
) -> bool:
    """Select only the explicit compact provider-card request contract."""

    if str(args.get("view") or "").strip().lower() != "card":
        return False
    if not _is_request_flag_enabled(args.get("include_providers"), default=True):
        return False
    if normalize_ptg2_mode(args.get("mode")) == PTG2_MODE_EXACT_SOURCE:
        raise PlanPricingProjectionUnsupported("factorized view=card does not support exact_source mode")
    requested_offset = max(int(getattr(pagination, "offset", 0) or 0), 0)
    requested_limit = max(int(getattr(pagination, "limit", 25) or 25), 1)
    if requested_offset + requested_limit > _FACTORIZED_CARD_MAX_WINDOW:
        raise PlanPricingProjectionUnsupported("view=card requires offset + limit to be at most 200")
    has_zip = bool(str(args.get("zip5") or args.get("zip") or "").strip())
    has_latitude = args.get("lat") is not None
    has_longitude = args.get("long") is not None
    if has_latitude != has_longitude:
        raise PlanPricingProjectionUnsupported("factorized view=card requires both latitude and longitude")
    if not has_zip and not (has_latitude and has_longitude):
        raise PlanPricingProjectionUnsupported("factorized view=card requires ZIP5 or coordinates")
    if _is_cost_order_descending(args):
        raise PlanPricingProjectionUnsupported("factorized view=card currently supports ascending cost order only")
    return True


def _factorized_card_code_identity(
    args: Mapping[str, Any],
) -> tuple[str, str]:
    """Return the projection's canonical CPT/HCPCS-compatible identity."""

    code_identity = _plan_pricing_projection_code_identity(
        args.get("code_system"),
        args.get("code"),
    )
    if code_identity is None:
        raise PlanPricingProjectionUnsupported("factorized view=card requires code_system and code")
    return code_identity


def _factorized_card_frozen_taxonomy(
    args: Mapping[str, Any], *, provider_alias: str = "provider", minimum_score: int = 0, ownership_clause: str = ""
) -> tuple[str, dict[str, Any]]:
    """Bind stored taxonomy and exact address eligibility before card selection."""
    minimum_sources = parse_min_address_sources(args)
    parameters = {"min_address_sources": minimum_sources} if minimum_sources else {}
    clauses = []
    if minimum_sources or minimum_score:
        clauses.append(
            qualifying_cell_sql(
                provider_alias, minimum_sources, minimum_score=minimum_score, ownership_clause=ownership_clause
            )
        )
    rule = serving_override("_inferred_provider_taxonomy_rule", _inferred_provider_taxonomy_rule)(dict(args))
    if rule is not None:
        parameters["taxonomy_codes"] = sorted(
            {str(code).strip().upper() for code in rule.taxonomy_codes if str(code).strip()}
        )
        clauses.append(
            f"{provider_alias}.entity_type_code = 1 AND EXISTS ("
            f"SELECT 1 FROM unnest({provider_alias}.taxonomy_codes) AS stored_taxonomy(taxonomy_code) "
            "WHERE UPPER(BTRIM(stored_taxonomy.taxonomy_code)) = ANY(CAST(:taxonomy_codes AS varchar[])))"
        )
    return ("AND " + " AND ".join(clauses) if clauses else ""), parameters


def _factorized_card_provider_fragment(
    provider_by_field: Mapping[str, Any],
) -> _FactorizedFrozenProviderCell:
    """Validate one immutable provider fragment before serving it."""

    raw_fragment = provider_by_field.get("fragment")
    if isinstance(raw_fragment, memoryview):
        raw_fragment = raw_fragment.tobytes()
    if not isinstance(raw_fragment, (str, bytes, bytearray)):
        raise PTG2ManifestArtifactError("plan-pricing provider-cell fragment is invalid")
    try:
        fragment_by_field = json.loads(raw_fragment)
    except (TypeError, ValueError, UnicodeDecodeError) as exc:
        raise PTG2ManifestArtifactError("plan-pricing provider-cell fragment is invalid") from exc
    required_fields = set(_FACTORIZED_CARD_PROVIDER_FIELDS)
    if not isinstance(fragment_by_field, dict) or not required_fields.issubset(fragment_by_field):
        raise PTG2ManifestArtifactError("plan-pricing provider-cell fragment is incomplete")
    try:
        npi = int(provider_by_field["npi"])
    except (KeyError, TypeError, ValueError) as exc:
        raise PTG2ManifestArtifactError("plan-pricing provider-cell NPI is invalid") from exc
    geo_cell = str(provider_by_field.get("geo_cell") or "")
    taxonomy_codes = {
        str(taxonomy_code or "").strip().upper() for taxonomy_code in provider_by_field.get("taxonomy_codes") or ()
    }
    fragment_taxonomy = str(fragment_by_field.get("taxonomy_code") or "").strip().upper()
    if (
        npi <= 0
        or fragment_by_field.get("npi") != npi
        or fragment_by_field.get("zip5") != geo_cell
        or fragment_by_field.get("entity_type_code") != provider_by_field.get("entity_type_code")
        or (fragment_taxonomy and fragment_taxonomy not in taxonomy_codes)
    ):
        raise PTG2ManifestArtifactError("plan-pricing provider-cell fragment disagrees with its key")
    return _FactorizedFrozenProviderCell(npi, geo_cell, fragment_by_field)


def _factorized_card_candidate_query(taxonomy_sql: str, *, binding_ordinals: tuple[int, ...] | None = None) -> Any:
    """Build one release-wide bounded candidate query."""

    binding_sql = (
        ""
        if binding_ordinals is None
        else "\n      AND binding_ordinal = ANY(CAST(:allowed_binding_ordinals AS integer[]))"
    )
    statement = text(
        _FACTORIZED_CARD_CANDIDATE_SQL.format(
            profile_table=_plan_pricing_projection_table("plan_pricing_rate_profile"),
            membership_table=_plan_pricing_projection_table("plan_pricing_provider_membership"),
            provider_table=_plan_pricing_projection_table("plan_pricing_provider_cell"),
            taxonomy_sql=taxonomy_sql,
            binding_sql=binding_sql,
        )
    )
    return (
        statement
        if binding_ordinals is None
        else statement.bindparams(_factorized_card_binding_parameter(binding_ordinals))
    )


def _factorized_card_candidate_metadata(
    candidate_rows: Sequence[Mapping[str, Any]],
) -> tuple[Mapping[str, Any], int, bool]:
    """Validate the one admission receipt repeated on candidate rows."""

    if not candidate_rows:
        raise PTG2ManifestArtifactError("plan-pricing candidate query returned no metadata")
    metadata_by_field = candidate_rows[0]
    metadata_field_names = (
        "total_lower_bound",
        "profile_exhausted",
        "unread_minimum_rate",
        "boundary_rate",
        "provider_set_count",
        "membership_count",
        "profiles_valid",
    )
    if any(
        any(
            candidate_by_field.get(field_name) != metadata_by_field.get(field_name)
            for field_name in metadata_field_names
        )
        for candidate_by_field in candidate_rows[1:]
    ):
        raise PTG2ManifestArtifactError("plan-pricing candidate metadata is inconsistent")
    try:
        provider_set_count = int(metadata_by_field.get("provider_set_count") or 0)
        membership_count = int(metadata_by_field.get("membership_count") or 0)
        total_lower_bound = int(metadata_by_field.get("total_lower_bound") or 0)
    except (TypeError, ValueError) as exc:
        raise PTG2ManifestArtifactError("plan-pricing candidate metadata is invalid") from exc
    if provider_set_count > serving_override(
        "_FACTORIZED_CARD_PROVIDER_SET_LIMIT", _FACTORIZED_CARD_PROVIDER_SET_LIMIT
    ):
        raise PTG2OnlineWorkBudgetExceeded("code_sets")
    if membership_count > serving_override("_FACTORIZED_CARD_MEMBERSHIP_LIMIT", _FACTORIZED_CARD_MEMBERSHIP_LIMIT):
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    if metadata_by_field.get("profiles_valid") is not True:
        raise PTG2ManifestArtifactError("plan-pricing candidate rate profile is invalid")
    profile_exhausted = metadata_by_field.get("profile_exhausted")
    if not isinstance(profile_exhausted, bool):
        raise PTG2ManifestArtifactError("plan-pricing candidate exhaustion proof is invalid")
    return metadata_by_field, total_lower_bound, profile_exhausted


def _factorized_card_candidate_selection(
    candidate_rows: Sequence[Mapping[str, Any]],
    *,
    target_count: int,
    candidate_limit: int,
) -> _FactorizedCardCandidateSelection:
    """Validate candidate admission, tie completeness, and progressive total."""

    metadata, total_lower_bound, profile_exhausted = _factorized_card_candidate_metadata(candidate_rows)
    minimum_rate_by_npi: dict[int, Decimal] = {}
    for candidate_by_field in candidate_rows:
        if candidate_by_field.get("npi") is None:
            continue
        try:
            npi = int(candidate_by_field["npi"])
            minimum_rate = Decimal(candidate_by_field["minimum_rate"])
        except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
            raise PTG2ManifestArtifactError("plan-pricing candidate query returned an invalid NPI") from exc
        if npi <= 0 or npi in minimum_rate_by_npi:
            raise PTG2ManifestArtifactError("plan-pricing candidate query returned an invalid NPI")
        minimum_rate_by_npi[npi] = minimum_rate
    if len(minimum_rate_by_npi) > candidate_limit:
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    if total_lower_bound < len(minimum_rate_by_npi):
        raise PTG2ManifestArtifactError("plan-pricing candidate total is inconsistent")
    boundary_rate = metadata.get("boundary_rate")
    unread_rate = metadata.get("unread_minimum_rate")
    if not profile_exhausted and (
        boundary_rate is None
        or unread_rate is None
        or Decimal(unread_rate) <= Decimal(boundary_rate)
        or total_lower_bound < max(int(target_count), 1)
    ):
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    return _FactorizedCardCandidateSelection(
        minimum_rate_by_npi,
        total_lower_bound,
        profile_exhausted,
    )


async def _factorized_card_candidates(
    session: Any,
    projection_id: str,
    code_identity: tuple[str, str],
    selected_geo_cells: Sequence[str],
    args: Mapping[str, Any],
    target_count: int,
    *,
    binding_ordinals: tuple[int, ...] | None = None,
) -> _FactorizedCardCandidateSelection:
    """Read one bounded candidate prefix across admitted release bindings."""
    if not selected_geo_cells or binding_ordinals == ():
        return _FactorizedCardCandidateSelection({}, 0, True)
    taxonomy_sql, taxonomy_parameters, _guard = await session_frozen_taxonomy(session, args)
    candidate_limit = max(
        serving_override("_ptg2_manifest_location_match_limit", _ptg2_manifest_location_match_limit)(), target_count
    )
    candidate_result = await session.execute(
        _factorized_card_candidate_query(
            taxonomy_sql,
            **({"binding_ordinals": binding_ordinals} if binding_ordinals is not None else {}),
        ),
        {
            "projection_id": projection_id,
            "code_system": code_identity[0],
            "code": code_identity[1],
            "geo_cells": list(selected_geo_cells),
            "provider_set_limit": serving_override(
                "_FACTORIZED_CARD_PROVIDER_SET_LIMIT", _FACTORIZED_CARD_PROVIDER_SET_LIMIT
            ),
            "provider_set_probe_limit": serving_override(
                "_FACTORIZED_CARD_PROVIDER_SET_LIMIT", _FACTORIZED_CARD_PROVIDER_SET_LIMIT
            )
            + 1,
            "membership_limit": serving_override(
                "_FACTORIZED_CARD_MEMBERSHIP_LIMIT", _FACTORIZED_CARD_MEMBERSHIP_LIMIT
            ),
            "boundary_offset": max(int(target_count), 1) - 1,
            "candidate_probe_limit": candidate_limit + 1,
            **scoped_address_parameters(taxonomy_parameters),
        },
    )
    return _factorized_card_candidate_selection(
        candidate_result.mappings().all(),
        target_count=target_count,
        candidate_limit=candidate_limit,
    )


def _factorized_card_completion_query(taxonomy_sql: str, *, binding_ordinals: tuple[int, ...] | None = None) -> Any:
    """Build one exact selected-NPI completion and frozen-cell query."""

    binding_sql = (
        ""
        if binding_ordinals is None
        else "\n      AND member.binding_ordinal = ANY(CAST(:allowed_binding_ordinals AS integer[]))"
    )
    statement = text(
        _FACTORIZED_CARD_COMPLETION_SQL.format(
            profile_table=_plan_pricing_projection_table("plan_pricing_rate_profile"),
            membership_table=_plan_pricing_projection_table("plan_pricing_provider_membership"),
            provider_table=_plan_pricing_projection_table("plan_pricing_provider_cell"),
            taxonomy_sql=taxonomy_sql,
            binding_sql=binding_sql,
        )
    )
    return (
        statement
        if binding_ordinals is None
        else statement.bindparams(_factorized_card_binding_parameter(binding_ordinals))
    )


def _factorized_card_payload(
    completion_by_field: Mapping[str, Any],
) -> dict[str, Any]:
    """Validate exact selected-NPI statistics and shape one compact card."""

    try:
        minimum_rate = Decimal(completion_by_field["minimum_rate"])
        maximum_rate = Decimal(completion_by_field["maximum_rate"])
        rate_count = int(completion_by_field["rate_count"])
    except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
        raise PTG2ManifestArtifactError("plan-pricing selected-provider rates are incomplete") from exc
    if minimum_rate < 0 or maximum_rate < minimum_rate or rate_count <= 0:
        raise PTG2ManifestArtifactError("plan-pricing selected-provider rates are invalid")
    provider_cell = _factorized_card_provider_fragment(completion_by_field)
    payload_by_field = {
        field_name: provider_cell.fragment[field_name] for field_name in _FACTORIZED_CARD_PROVIDER_FIELDS
    }
    payload_by_field.update(
        {
            "minimum_negotiated_rate": _coerce_numeric_rate(minimum_rate),
            "maximum_negotiated_rate": _coerce_numeric_rate(maximum_rate),
            "rate_count": rate_count,
        }
    )
    return payload_by_field


def _factorized_card_completion_metadata(
    completion_rows: Sequence[Mapping[str, Any]],
) -> None:
    """Validate one repeated selected-profile admission receipt."""

    metadata_by_field = completion_rows[0]
    metadata_field_names = (
        "membership_count",
        "provider_set_count",
        "rate_value_count",
        "profiles_valid",
    )
    if any(
        any(
            completion_by_field.get(field_name) != metadata_by_field.get(field_name)
            for field_name in metadata_field_names
        )
        for completion_by_field in completion_rows[1:]
    ):
        raise PTG2ManifestArtifactError("plan-pricing selected-provider metadata is inconsistent")
    try:
        membership_count = int(metadata_by_field.get("membership_count") or 0)
        provider_set_count = int(metadata_by_field.get("provider_set_count") or 0)
        rate_value_count = int(metadata_by_field.get("rate_value_count") or 0)
    except (TypeError, ValueError) as exc:
        raise PTG2ManifestArtifactError("plan-pricing selected-provider metadata is invalid") from exc
    if membership_count > serving_override("_FACTORIZED_CARD_MEMBERSHIP_LIMIT", _FACTORIZED_CARD_MEMBERSHIP_LIMIT):
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    if provider_set_count > serving_override(
        "_FACTORIZED_CARD_PROVIDER_SET_LIMIT", _FACTORIZED_CARD_PROVIDER_SET_LIMIT
    ):
        raise PTG2OnlineWorkBudgetExceeded("code_sets")
    if rate_value_count > serving_override("_FACTORIZED_CARD_RATE_VALUE_LIMIT", _FACTORIZED_CARD_RATE_VALUE_LIMIT):
        raise PTG2OnlineWorkBudgetExceeded("rate_values")
    if metadata_by_field.get("profiles_valid") is not True:
        raise PTG2ManifestArtifactError("plan-pricing selected-provider rate profile is invalid")


def _factorized_card_completion_items(
    completion_rows: Sequence[Mapping[str, Any]],
    selected_npis: tuple[int, ...],
    expected_minimum_by_npi: Mapping[int, Decimal],
) -> list[dict[str, Any]]:
    """Validate completion admission, frozen cells, and exact minima."""

    if not completion_rows and selected_npis:
        raise PTG2ManifestArtifactError("plan-pricing selected-provider completion returned no rows")
    if not selected_npis:
        return []
    _factorized_card_completion_metadata(completion_rows)
    item_by_npi: dict[int, dict[str, Any]] = {}
    for completion_by_field in completion_rows:
        npi = int(completion_by_field["npi"])
        if npi in item_by_npi or npi not in selected_npis:
            raise PTG2ManifestArtifactError("plan-pricing selected-provider completion is inconsistent")
        payload_by_field = _factorized_card_payload(completion_by_field)
        if Decimal(completion_by_field["minimum_rate"]) != (expected_minimum_by_npi[npi]):
            raise PTG2ManifestArtifactError("plan-pricing selected-provider minimum changed during completion")
        item_by_npi[npi] = payload_by_field
    if set(item_by_npi) != set(selected_npis):
        raise PTG2ManifestArtifactError("plan-pricing selected-provider completion lost a provider")
    return sorted(
        item_by_npi.values(),
        key=lambda item: (
            Decimal(str(item["minimum_negotiated_rate"])),
            int(item["npi"]),
        ),
    )


async def _factorized_card_complete_selected_npis(
    session: Any,
    projection_id: str,
    code_identity: tuple[str, str],
    selected_geo_cells: Sequence[str],
    args: Mapping[str, Any],
    selected_npis: tuple[int, ...],
    expected_minimum_by_npi: Mapping[int, Decimal],
    *,
    binding_ordinals: tuple[int, ...] | None = None,
) -> list[dict[str, Any]]:
    """Complete selected NPIs once across admitted bindings and frozen cells."""
    if not selected_npis or binding_ordinals == ():
        return []
    taxonomy_sql, taxonomy_parameters, ownership_clause = await session_frozen_taxonomy(session, args)
    completion_result = await session.execute(
        _factorized_card_completion_query(
            taxonomy_sql,
            **({"binding_ordinals": binding_ordinals} if binding_ordinals is not None else {}),
        ),
        {
            "projection_id": projection_id,
            "code_system": code_identity[0],
            "code": code_identity[1],
            "selected_npis": list(selected_npis),
            "geo_cells": list(selected_geo_cells),
            "membership_limit": serving_override(
                "_FACTORIZED_CARD_MEMBERSHIP_LIMIT", _FACTORIZED_CARD_MEMBERSHIP_LIMIT
            ),
            "membership_probe_limit": serving_override(
                "_FACTORIZED_CARD_MEMBERSHIP_LIMIT", _FACTORIZED_CARD_MEMBERSHIP_LIMIT
            )
            + 1,
            "provider_set_limit": serving_override(
                "_FACTORIZED_CARD_PROVIDER_SET_LIMIT", _FACTORIZED_CARD_PROVIDER_SET_LIMIT
            ),
            "provider_set_probe_limit": (
                serving_override("_FACTORIZED_CARD_PROVIDER_SET_LIMIT", _FACTORIZED_CARD_PROVIDER_SET_LIMIT) + 1
            ),
            "rate_value_limit": serving_override(
                "_FACTORIZED_CARD_RATE_VALUE_LIMIT", _FACTORIZED_CARD_RATE_VALUE_LIMIT
            ),
            **scoped_address_parameters(taxonomy_parameters),
        },
    )
    cards = _factorized_card_completion_items(
        completion_result.mappings().all(), selected_npis, expected_minimum_by_npi
    )
    return await qualifying_compact_offices(
        session, cards, parse_min_address_sources(args), ownership_clause=ownership_clause
    )


def _factorized_card_projection_id(
    release_selection: PlanReleaseServingSelection,
) -> str:
    """Require the exact attached factorized projection identity."""

    projection_id = str(release_selection.pricing_projection_id or "").strip()
    if (
        release_selection.pricing_projection_contract not in PLAN_PRICING_FACTORIZED_CONTRACTS
        or re.fullmatch(r"[0-9a-f]{64}", projection_id) is None
    ):
        raise PlanPricingProjectionUnavailable("the selected release has no compatible factorized projection")
    return projection_id


def _factorized_card_response(
    release_selection: PlanReleaseServingSelection,
    args: dict[str, Any],
    pagination: Any,
    card_items: list[dict[str, Any]],
    candidate_selection: _FactorizedCardCandidateSelection,
    *,
    has_geo_cells: bool,
    contributing_bindings: tuple[PlanReleaseSnapshotBinding, ...] | None = None,
) -> dict[str, Any]:
    """Shape one compact page with progressive or exact total metadata."""

    start = max(int(getattr(pagination, "offset", 0) or 0), 0)
    limit = max(int(getattr(pagination, "limit", 25) or 25), 1)
    page_item_list = card_items[start : start + limit]
    query_by_field = _plan_release_no_match_query(release_selection, args, contributing_bindings=contributing_bindings)
    query_by_field |= _plan_pricing_projection_query(args, result_type="provider_cards")
    query_by_field.update(
        view="card",
        include_providers=True,
        projection_contract=wire_projection_contract(release_selection.pricing_projection_contract),
        source="plan_pricing_projection",
        status=("matched" if candidate_selection.minimum_rate_by_npi else "no_match"),
    )
    response_by_field = {
        "result_type": "provider_cards",
        "result_state": (
            "matched"
            if candidate_selection.minimum_rate_by_npi
            else ("no_matching_rates" if has_geo_cells else "no_match_in_radius")
        ),
        "pricing_scope": "plan_scoped_ptg",
        "resolved": True,
        "items": page_item_list,
        "pagination": {
            "total": candidate_selection.total_lower_bound,
            "total_is_exact": candidate_selection.total_is_exact,
            "total_lower_bound": candidate_selection.total_lower_bound,
            "limit": limit,
            "offset": start,
            "page": (start // limit) + 1,
            "has_more": start + len(page_item_list) < candidate_selection.total_lower_bound,
        },
        "query": query_by_field,
    }
    return (
        annotate_plan_release_response(
            response_by_field,
            release_selection,
            contributing_bindings=contributing_bindings,
        )
        or response_by_field
    )


async def _search_factorized_plan_release_cards(
    session: Any,
    args: dict[str, Any],
    pagination: Any,
    release_selection: PlanReleaseServingSelection,
) -> dict[str, Any]:
    """Serve compact cards with one source admission before both bounded reads."""

    projection_id = _factorized_card_projection_id(release_selection)
    code_identity = _factorized_card_code_identity(args)
    _uses_factorized_release_cards(args, pagination)
    _factorized_card_frozen_taxonomy(args)
    release_bindings = await serving_override("admitted_plan_release_bindings", admitted_plan_release_bindings)(
        session, release_selection
    )
    binding_ordinals = tuple(binding.binding_ordinal for binding in release_bindings)
    binding_options = (
        {"binding_ordinals": binding_ordinals}
        if serving_override("current_network_address_scope", current_network_address_scope)() is not None
        else {}
    )
    selected_geo_cells = await serving_override(
        "_plan_pricing_projection_geo_cells", _plan_pricing_projection_geo_cells
    )(session, args, result_type="provider_cards")
    target_count = max(
        int(getattr(pagination, "offset", 0) or 0) + int(getattr(pagination, "limit", 25) or 25) + 1,
        1,
    )
    from api.plan_pricing.geographic.cards import geographic_cards, legacy_factorized_cards

    if release_selection.pricing_projection_contract == FACTOR_CONTRACT:
        candidate_selection, card_items = await geographic_cards(
            session, release_selection, code_identity, selected_geo_cells, binding_ordinals, args, target_count
        )
    else:
        candidate_selection, card_items = await legacy_factorized_cards(
            session, projection_id, code_identity, selected_geo_cells, args, target_count, binding_options
        )
    return _factorized_card_response(
        release_selection,
        args,
        pagination,
        card_items,
        candidate_selection,
        has_geo_cells=bool(selected_geo_cells),
        contributing_bindings=release_bindings,
    )
