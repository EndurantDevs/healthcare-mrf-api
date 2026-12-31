# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Lossless per-site deduplication for flat provider address responses."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from api.npi_address_alias_hydration import DEDUPED_LINE_VARIANTS_FIELD
from api.npi_address_alias_hydration import MERGED_ADDRESS_KEYS_FIELD as MERGED_ADDRESS_KEYS_FIELD
from api.npi_address_alias_hydration import STATUS_RANK as _STATUS_RANK
from api.npi_address_alias_hydration import apply_collapsed_mrf_source_details as apply_collapsed_mrf_source_details
from api.npi_address_alias_hydration import bind_merged_office_address_keys as bind_merged_office_address_keys
from api.npi_address_alias_hydration import build_mrf_source_detail as build_mrf_source_detail
from api.npi_address_alias_hydration import can_merge_status as _can_merge_status
from api.npi_address_alias_hydration import can_symmetrically_merge_status as _can_symmetrically_merge_status_values
from api.npi_address_alias_hydration import collect_list_selected_location_keys as collect_list_selected_location_keys
from api.npi_address_alias_hydration import current_merged_office_address_keys as current_merged_office_address_keys
from api.npi_address_alias_hydration import distinct_variant_fhir_payers as _distinct_variant_fhir_payers
from api.npi_address_alias_hydration import extract_merged_office_address_keys as extract_merged_office_address_keys
from api.npi_address_alias_hydration import group_mrf_source_details_by_pair as group_mrf_source_details_by_pair
from api.npi_address_alias_hydration import merge_mrf_source_detail_entries as merge_mrf_source_detail_entries
from api.npi_address_alias_hydration import merge_ordered_collapsed_members as _merge_ordered_collapsed_members
from api.npi_address_alias_hydration import merged_address_keys_for_row as merged_address_keys_for_row
from api.npi_address_alias_hydration import mrf_source_address_pairs as mrf_source_address_pairs
from api.npi_address_alias_hydration import mrf_source_pair as mrf_source_pair
from api.npi_address_alias_hydration import record_merged_office_address_keys as record_merged_office_address_keys
from api.npi_address_alias_hydration import resolved_row_npi as _resolved_row_npi
from api.npi_address_alias_hydration import restore_merged_office_address_keys as restore_merged_office_address_keys
from api.npi_address_alias_hydration import rollup_merged_office_memberships as rollup_merged_office_memberships
from api.npi_address_alias_hydration import snapshot_merged_office_address_keys as snapshot_merged_office_address_keys
from api.npi_address_alias_hydration import sync_detail_cache_merged_entry as sync_detail_cache_merged_entry
from api.npi_address_score_helpers import (
    _address_site_keys,
    _effective_score_number,
    _has_calibrated_practice_score,
    _is_facility_completeness_row,
    _is_public_street_level_address,
    _merge_alias_hydrated_evidence,
)
from api.npi_address_score_helpers import merge_hydrated_list_locations as merge_hydrated_list_locations
from api.npi_address_site_collapse_native import (
    SiteIdentityEntry,
    fast_canonical_uuid,
    merge_ranked_collapsed_rows,
    partition_multi_site_candidates,
    plan_multi_site_groups,
)
from api.npi_address_unit_signature import LEADING_ZERO_VALUE_RE as _LEADING_ZERO_VALUE_RE
from api.npi_address_unit_signature import PLACEHOLDER_UNIT_VALUES as _PLACEHOLDER_UNIT_VALUES
from api.npi_address_unit_signature import ROMAN_TO_ARABIC as _ROMAN_TO_ARABIC
from api.npi_address_unit_signature import UnitSignature as _UnitSignature
from api.npi_address_unit_signature import ascending_endpoint_suppliers as _ascending_endpoint_suppliers
from api.npi_address_unit_signature import candidate_container_pair as _candidate_container_pair
from api.npi_address_unit_signature import candidate_hyphen_join as _candidate_hyphen_join
from api.npi_address_unit_signature import collect_observed_sig_tenants as _collect_observed_sig_tenants
from api.npi_address_unit_signature import compute_site_residue_flags as _compute_site_residue_flags
from api.npi_address_unit_signature import deglue_num_token as _deglue_num_token
from api.npi_address_unit_signature import has_concrete_unit_parts as _has_concrete_unit_parts
from api.npi_address_unit_signature import has_container_residue as _has_container_residue
from api.npi_address_unit_signature import has_extra_variant_container_conflict as _has_extra_variant_container_conflict
from api.npi_address_unit_signature import has_hidden_extra_unit_variant as _has_hidden_extra_unit_variant
from api.npi_address_unit_signature import has_internal_container_conflict as _has_internal_container_conflict
from api.npi_address_unit_signature import has_overlapping_container as _has_overlapping_container
from api.npi_address_unit_signature import has_pass2_container_conflict as _has_pass2_container_conflict
from api.npi_address_unit_signature import has_qualifier_conflict as _has_qualifier_conflict
from api.npi_address_unit_signature import has_unresolved_ascending_hyphen as _has_unresolved_ascending_hyphen
from api.npi_address_unit_signature import is_ambiguous_range_or_compound as _is_ambiguous_range_or_compound
from api.npi_address_unit_signature import is_bare_unit_signature as _is_row_bare
from api.npi_address_unit_signature import is_numeric_range as _is_numeric_range
from api.npi_address_unit_signature import merge_sig_qualifiers as _merge_sig_qualifiers
from api.npi_address_unit_signature import norm_containers as _norm_containers
from api.npi_address_unit_signature import norm_tenant_value as _norm_tenant_value
from api.npi_address_unit_signature import parse_unit_signature as _parse_unit_signature
from api.npi_address_unit_signature import qualifier_veto_keys as _qualifier_veto_keys
from api.npi_address_unit_signature import resolve_negative_tenants as _resolve_negative_tenants
from api.npi_address_unit_signature import resolve_positive_container_pairs as _resolve_positive_container_pairs
from api.npi_address_unit_signature import tenant_family as _tenant_family
from api.npi_address_unit_signature import unit_completeness_tier as _unit_completeness_tier

_RESIDUE_SUPPLIER_SCOPE: tuple[tuple[str, str], ...] = (("_residue", ""),)


def can_fold_site_specificity(
    network_scope: Any,
    *,
    min_address_sources: int = 0,
    has_insurance_filter: bool = False,
) -> bool:
    """Allow bare/floor/container specificity folds only when filters cannot conceal sibling suites."""
    if min_address_sources > 0 or has_insurance_filter:
        return False
    if network_scope is None:
        return True
    return (
        getattr(network_scope, "network_ids", None) is None
        and getattr(network_scope, "legacy_checksums", None) is None
        and not getattr(network_scope, "excluded_network_ids", None)
    )


@dataclass(frozen=True, slots=True)
class _ParsedRow:
    index: int
    row: dict[str, Any]
    address_key: str
    site_key: str
    sig: _UnitSignature
    variant_sigs: tuple[_UnitSignature, ...]
    is_bare: bool
    calibrated_score: int | None
    is_calibrated: bool
    is_inferred: bool
    status: str


@dataclass(frozen=True, slots=True)
class _SiteAliasIndex:
    positive_tenants_by_key: dict[tuple[str, tuple[tuple[str, str], ...], str], tuple[_ParsedRow, ...]]
    positive_pair_suppliers_by_key: dict[tuple[str, str], tuple[_ParsedRow, ...]]
    all_tenants_by_container: dict[tuple[tuple[str, str], ...], set[str]]
    container_by_pair: dict[tuple[str, str], tuple[tuple[str, str], ...]]
    all_containers_by_pair: dict[tuple[str, str], frozenset[tuple[tuple[str, str], ...]]]
    all_contained_tenants: frozenset[str]
    all_multi_container_members: frozenset[tuple[str, str]]
    observed_tenants: frozenset[str]
    container_residue_tenants: frozenset[str]
    ascending_endpoint_suppliers: dict[tuple[tuple[tuple[str, str], ...], str], frozenset[str]]
    uncontained_shorthand_prefixes_by_tenant: dict[str, frozenset[str]]
    bare_tenants: set[str]
    extra_non_bare_containers: tuple[tuple[tuple[str, str], ...], ...]
    allow_shorthand_rewrites: bool = True


merge_alias_hydrated_evidence = _merge_alias_hydrated_evidence


def _row_status(row: Mapping[str, Any]) -> str:
    status = str(row.get("location_status") or "unknown").strip().lower()
    return status if status in _STATUS_RANK else "unknown"


def _row_score_int(row: Mapping[str, Any]) -> int | None:
    score = _effective_score_number(row)
    return int(round(float(score))) if score is not None else None


def _site_collapse_identity(
    row: Any,
    *,
    include_facility: bool = False,
    known_site_key: str | None = None,
) -> tuple[str, str] | None:
    if not isinstance(row, dict) or str(row.get("type") or "").strip().lower() == "mail":
        return None
    is_excluded = row.get("is_telehealth_only") or row.get("is_pmb")
    if is_excluded or (not include_facility and _is_facility_completeness_row(row)):
        return None
    if not _is_public_street_level_address(row):
        return None
    if row.get("_address_site_key_status") == "conflicting":
        return None
    address_key = fast_canonical_uuid(row.get("address_key"))
    if not address_key:
        return None
    if known_site_key is not None:
        return (address_key, known_site_key) if known_site_key else None
    site_keys = _address_site_keys(row)
    if len(site_keys) != 1:
        return None
    site_key = fast_canonical_uuid(site_keys[0])
    return (address_key, site_key) if site_key else None


def _parse_site_row(index: int, row: dict[str, Any], address_key: str, site_key: str) -> _ParsedRow:
    first_line = str(row.get("first_line") or "")
    second_line = str(row.get("second_line") or "")
    base_sig = _parse_unit_signature(first_line, second_line)
    deduped_variants = row.get(DEDUPED_LINE_VARIANTS_FIELD)
    if deduped_variants:
        variant_sigs = [_parse_unit_signature(str(v_l1 or ""), str(v_l2 or "")) for v_l1, v_l2 in deduped_variants]
        sig = _merge_sig_qualifiers(base_sig, variant_sigs)
        all_variant_sigs = (base_sig, *variant_sigs)
    else:
        sig = base_sig
        all_variant_sigs = (base_sig,)
    return _ParsedRow(
        index=index,
        row=row,
        address_key=address_key,
        site_key=site_key,
        sig=sig,
        variant_sigs=all_variant_sigs,
        is_bare=_is_row_bare(address_key, site_key, sig),
        calibrated_score=_row_score_int(row),
        is_calibrated=_has_calibrated_practice_score(row),
        is_inferred=bool(row.get("_is_inferred_npi")),
        status=_row_status(row),
    )


def _is_score_compatible(first: _ParsedRow, second: _ParsedRow) -> bool:
    return (
        first.is_calibrated
        and second.is_calibrated
        and first.calibrated_score is not None
        and first.is_inferred == second.is_inferred
        and first.calibrated_score == second.calibrated_score
    )


def _is_qualifier_compatible(first: _ParsedRow, second: _ParsedRow) -> bool:
    if first.sig.floors and second.sig.floors and first.sig.floors != second.sig.floors:
        return False
    if first.sig.wings and second.sig.wings and first.sig.wings != second.sig.wings:
        return False
    if len(first.variant_sigs) == 1 and len(second.variant_sigs) == 1:
        return True
    return not _has_extra_variant_container_conflict(first.sig, first.variant_sigs, second.sig, second.variant_sigs)


def _can_symmetrically_merge_status(first: _ParsedRow, second: _ParsedRow) -> bool:
    return _can_symmetrically_merge_status_values(first.status, second.status)


def _has_other_ascending_supplier(
    site_index: _SiteAliasIndex,
    container_key: tuple[tuple[str, str], ...],
    tval: str,
    self_token: str,
) -> bool:
    if not site_index.ascending_endpoint_suppliers:
        return False
    suppliers = site_index.ascending_endpoint_suppliers.get((container_key, tval))
    if suppliers and (len(suppliers) > 1 or self_token not in suppliers):
        return True
    residue_suppliers = site_index.ascending_endpoint_suppliers.get((_RESIDUE_SUPPLIER_SCOPE, tval))
    return bool(residue_suppliers and (len(residue_suppliers) > 1 or self_token not in residue_suppliers))


def _has_compatible_positive_supplier(parsed_row: _ParsedRow, suppliers: Sequence[_ParsedRow]) -> bool:
    return any(
        _is_score_compatible(parsed_row, supplier)
        and _is_qualifier_compatible(parsed_row, supplier)
        and _can_symmetrically_merge_status(parsed_row, supplier)
        for supplier in suppliers
    )


def _guarded_hyphen_target(parsed_row: _ParsedRow, site_index: _SiteAliasIndex) -> str | None:
    if (
        not site_index.allow_shorthand_rewrites
        or parsed_row.sig.has_pmb
        or parsed_row.sig.other_parts
        or len(parsed_row.sig.tenants) != 1
    ):
        return None
    cand = _candidate_hyphen_join(parsed_row.sig.tenants[0][1], parsed_row.sig.has_compound_sep)
    if cand is None:
        return None
    norm_left, norm_right, joined = cand
    self_token = f"{norm_left}-{norm_right}"
    family = _tenant_family(parsed_row.sig.tenants[0][0])
    container_key = _norm_containers(parsed_row.sig)
    positive_suppliers = site_index.positive_tenants_by_key.get((family, container_key, joined), ())
    all_siblings = site_index.all_tenants_by_container.get(container_key, set())
    residue_tenants = site_index.container_residue_tenants
    if (
        not _has_compatible_positive_supplier(parsed_row, positive_suppliers)
        or norm_left in all_siblings
        or norm_right in all_siblings
        or (residue_tenants and (norm_left in residue_tenants or norm_right in residue_tenants))
        or _has_other_ascending_supplier(site_index, container_key, norm_left, self_token)
        or _has_other_ascending_supplier(site_index, container_key, norm_right, self_token)
    ):
        return None
    return joined


def _match_guarded_container_pair(
    parsed_row: _ParsedRow,
    raw_val: str,
    has_compound_sep: bool,
    site_index: _SiteAliasIndex,
    *,
    expected_prefix: str | None = None,
) -> tuple[tuple[tuple[str, str], ...], str] | None:
    if has_compound_sep:
        return None
    if "-" in raw_val:
        left, right = raw_val.split("-", 1)
        if left.isdigit() and right.isdigit():
            if _is_numeric_range(left, right):
                return None
            norm_left, norm_right = _norm_tenant_value(left), _norm_tenant_value(right)
            self_token = f"{norm_left}-{norm_right}"
            if (
                norm_left in site_index.bare_tenants
                or norm_right in site_index.bare_tenants
                or _has_other_ascending_supplier(site_index, (), norm_left, self_token)
                or _has_other_ascending_supplier(site_index, (), norm_right, self_token)
            ):
                return None
    cand_pair = _candidate_container_pair(raw_val, has_compound_sep)
    if cand_pair is None:
        return None
    matched_container = site_index.container_by_pair.get(cand_pair)
    if (
        matched_container is not None
        and (expected_prefix is None or matched_container[0][0] == expected_prefix)
        and _has_compatible_positive_supplier(parsed_row, site_index.positive_pair_suppliers_by_key.get(cand_pair, ()))
    ):
        return matched_container, cand_pair[1]
    return None


def _resolve_tenant_rewrite(
    parsed_row: _ParsedRow,
    family: str,
    container_key: tuple[tuple[str, str], ...],
    raw_tenant_val: str,
    site_index: _SiteAliasIndex,
) -> tuple[tuple[tuple[str, str], ...], str]:
    sig = parsed_row.sig
    hyphen_target = _guarded_hyphen_target(parsed_row, site_index)
    hyphen_cand = _candidate_hyphen_join(sig.tenants[0][1], sig.has_compound_sep)
    all_siblings = site_index.all_tenants_by_container.get(container_key, set())
    residue_tenants = site_index.container_residue_tenants
    has_any_hyphen = hyphen_target is not None or (
        site_index.allow_shorthand_rewrites
        and hyphen_cand is not None
        and hyphen_cand[2] in all_siblings
        and hyphen_cand[0] not in all_siblings
        and hyphen_cand[1] not in all_siblings
        and not (residue_tenants and (hyphen_cand[0] in residue_tenants or hyphen_cand[1] in residue_tenants))
        and not _has_other_ascending_supplier(
            site_index, container_key, hyphen_cand[0], f"{hyphen_cand[0]}-{hyphen_cand[1]}"
        )
        and not _has_other_ascending_supplier(
            site_index, container_key, hyphen_cand[1], f"{hyphen_cand[0]}-{hyphen_cand[1]}"
        )
    )
    is_bare_commercial = not container_key and family == "commercial"
    matched_pair = (
        _match_guarded_container_pair(parsed_row, raw_tenant_val, sig.has_compound_sep, site_index)
        if is_bare_commercial
        else None
    )
    pair_cand = _candidate_container_pair(raw_tenant_val, sig.has_compound_sep) if is_bare_commercial else None
    has_any_pair = matched_pair is not None or (
        pair_cand is not None and pair_cand in site_index.all_containers_by_pair
    )
    has_literal_contained = not container_key and raw_tenant_val in site_index.all_contained_tenants
    if (has_any_hyphen and has_any_pair) or (
        has_literal_contained and (hyphen_target is not None or matched_pair is not None)
    ):
        return container_key, raw_tenant_val
    if hyphen_target is not None:
        return container_key, hyphen_target
    if matched_pair is not None:
        return matched_pair
    return container_key, raw_tenant_val


def _pass1_alias_key(
    parsed_row: _ParsedRow,
    site_index: _SiteAliasIndex,
    *,
    allow_sibling_rewrites: bool = True,
) -> tuple[Any, ...] | None:
    sig = parsed_row.sig
    if (
        parsed_row.is_bare
        or sig.is_placeholder_unit
        or sig.has_pmb
        or sig.other_parts
        or sig.has_conflicting_residue
        or _is_ambiguous_range_or_compound(sig)
    ):
        return None
    can_rewrite = allow_sibling_rewrites and not sig.residue
    if len(sig.tenants) == 1:
        family = _tenant_family(sig.tenants[0][0])
        container_key = _norm_containers(sig)
        raw_tenant_val = _norm_tenant_value(sig.tenants[0][1])
        if can_rewrite:
            resolved_ckey, resolved_tval = _resolve_tenant_rewrite(
                parsed_row, family, container_key, raw_tenant_val, site_index
            )
            return ("tenant", family, resolved_ckey, resolved_tval, sig.residue)
        return ("tenant", family, container_key, raw_tenant_val, sig.residue)
    if not sig.tenants and len(sig.containers) == 1 and not sig.floors and not sig.wings:
        raw_container_val = sig.containers[0][1]
        norm_ckey = _norm_containers(sig)
        if (
            can_rewrite
            and "-" in raw_container_val
            and norm_ckey not in site_index.all_tenants_by_container
            and norm_ckey[0] not in site_index.all_multi_container_members
        ):
            matched_pair = _match_guarded_container_pair(
                parsed_row, raw_container_val, sig.has_compound_sep, site_index, expected_prefix=sig.containers[0][0]
            )
            if matched_pair is not None:
                return ("tenant", "commercial", matched_pair[0], matched_pair[1], sig.residue)
        return ("container", norm_ckey, sig.residue)
    if not sig.tenants and not sig.containers and sig.floors and not sig.wings:
        return ("floor", sig.floors, sig.residue)
    return None


def _winner_sort_key(parsed: _ParsedRow) -> tuple[Any, ...]:
    row = parsed.row
    sig = parsed.sig
    primary_tenant_prefix = sig.tenants[0][0] if sig.tenants else ""
    primary_tenant_val = sig.tenants[0][1] if sig.tenants else ""
    is_padded = bool(primary_tenant_val and _LEADING_ZERO_VALUE_RE.match(primary_tenant_val))
    is_roman = any(unit_value in _ROMAN_TO_ARABIC for _, unit_value in sig.containers)
    source_record_ids = row.get("source_record_ids")
    srid_count = len(source_record_ids) if isinstance(source_record_ids, list) else 0
    return (
        0 if parsed.is_calibrated else 1,
        -(parsed.calibrated_score if parsed.calibrated_score is not None else -1),
        -_unit_completeness_tier(parsed.is_bare, sig),
        _STATUS_RANK[parsed.status],
        sig.hygiene_penalty,
        0 if "-" not in primary_tenant_val else 1,
        1 if is_padded else 0,
        1 if is_roman else 0,
        -_distinct_variant_fhir_payers(row),
        -srid_count,
        -int(row.get("source_count") or 0),
        -int(row.get("distinct_payer_count") or 0),
        0 if primary_tenant_prefix == "ste" else 1,
        len(str(row.get("formatted_address") or "")),
        parsed.address_key,
    )


@dataclass(slots=True)
class _NegativeIndexAccum:
    all_tenants_by_container: dict[tuple[tuple[str, str], ...], set[str]]
    all_container_sets_by_pair: dict[tuple[str, str], set[tuple[tuple[str, str], ...]]]
    all_contained_tenants: set[str]
    all_multi_container_members: set[tuple[str, str]]
    container_residue_tenants: set[str]
    ascending_endpoint_suppliers: dict[tuple[tuple[tuple[str, str], ...], str], set[str]]
    shorthand_prefixes_by_tenant: dict[str, set[str]]
    bare_tenants: set[str]
    observed_tenants: frozenset[str]


def _record_negative_sig_evidence(
    sig: _UnitSignature, accum: _NegativeIndexAccum, *, force_container_residue: bool = False
) -> None:
    if sig.has_pmb:
        return
    ckey = _norm_containers(sig)
    if len(ckey) > 1:
        accum.all_multi_container_members.update(ckey)
    tenants = (*sig.tenants, *sig.unparsed_tenants) if sig.unparsed_tenants else sig.tenants
    if not tenants:
        return
    has_container_residue = force_container_residue or _has_container_residue(sig)
    single_raw = tenants[0][1] if len(tenants) == 1 else ""
    if (
        len(tenants) == 1
        and not any(sep in single_raw for sep in "-/&")
        and not single_raw.lower().startswith(("no", "num", "nbr"))
    ):
        norm_single = _norm_tenant_value(single_raw)
        expanded_tenants = (
            ((tenants[0][0], norm_single),) if norm_single and norm_single not in _PLACEHOLDER_UNIT_VALUES else ()
        )
    else:
        expanded_tenants = _resolve_negative_tenants(tenants, accum.observed_tenants)
        is_compound_src = sig.has_compound_sep or sig.has_unparsed_multi_unit or _is_ambiguous_range_or_compound(sig)
        for t_prefix, endpoint_val, supplier in _ascending_endpoint_suppliers(
            tenants, is_compound_source=is_compound_src
        ):
            accum.ascending_endpoint_suppliers.setdefault((ckey, endpoint_val), set()).add(supplier)
            if has_container_residue:
                accum.ascending_endpoint_suppliers.setdefault((_RESIDUE_SUPPLIER_SCOPE, endpoint_val), set()).add(
                    supplier
                )
            if len(ckey) > 1:
                for single_container in ckey:
                    accum.ascending_endpoint_suppliers.setdefault(((single_container,), endpoint_val), set()).add(
                        supplier
                    )
            if ckey and _tenant_family(t_prefix) == "commercial":
                for _, container_val in ckey:
                    accum.all_container_sets_by_pair.setdefault((container_val, endpoint_val), set()).add(ckey)
    if has_container_residue:
        accum.container_residue_tenants.update(tval for _, tval in expanded_tenants)
    for t_prefix, tval in expanded_tenants:
        accum.all_tenants_by_container.setdefault(ckey, set()).add(tval)
        if not ckey:
            accum.bare_tenants.add(tval)
            if _tenant_family(t_prefix) == "commercial" and (pair := _candidate_container_pair(tval, False)):
                accum.shorthand_prefixes_by_tenant.setdefault(pair[1], set()).add(pair[0])
            continue
        accum.all_contained_tenants.add(tval)
        if len(ckey) > 1:
            for single_container in ckey:
                accum.all_tenants_by_container.setdefault((single_container,), set()).add(tval)
        if _tenant_family(t_prefix) == "commercial":
            for _, container_val in ckey:
                accum.all_container_sets_by_pair.setdefault((container_val, tval), set()).add(ckey)


def _collect_extra_non_bare_containers(
    extra_parsed_rows: Sequence[_ParsedRow],
) -> tuple[tuple[tuple[str, str], ...], ...]:
    return tuple(
        _norm_containers(variant_sig)
        for extra_parsed in extra_parsed_rows
        if not extra_parsed.is_bare
        for variant_sig in (
            extra_parsed.variant_sigs
            if len(extra_parsed.variant_sigs) == 1
            else (*extra_parsed.variant_sigs, extra_parsed.sig)
        )
    )


def _new_negative_index_accum(parsed_rows: Sequence[_ParsedRow]) -> _NegativeIndexAccum:
    observed_tenants = _collect_observed_sig_tenants(
        [
            parsed.variant_sigs if len(parsed.variant_sigs) == 1 else (*parsed.variant_sigs, parsed.sig)
            for parsed in parsed_rows
        ]
    )
    return _NegativeIndexAccum({}, {}, set(), set(), set(), {}, {}, set(), observed_tenants)


def _index_visible_positive_suppliers(
    visible_parsed_rows: Sequence[_ParsedRow],
) -> tuple[
    dict[tuple[str, tuple[tuple[str, str], ...], str], tuple[_ParsedRow, ...]],
    dict[tuple[str, str], tuple[_ParsedRow, ...]],
    dict[tuple[str, str], set[tuple[tuple[str, str], ...]]],
]:
    positive_tenants_by_key: dict[tuple[str, tuple[tuple[str, str], ...], str], list[_ParsedRow]] = {}
    positive_pairs_by_key: dict[tuple[str, str], list[_ParsedRow]] = {}
    container_sets_by_pair: dict[tuple[str, str], set[tuple[tuple[str, str], ...]]] = {}
    for parsed in visible_parsed_rows:
        if (
            len(parsed.sig.tenants) != 1
            or parsed.sig.has_pmb
            or parsed.sig.other_parts
            or parsed.sig.is_placeholder_unit
            or parsed.sig.residue
            or parsed.sig.has_conflicting_residue
        ):
            continue
        fam = _tenant_family(parsed.sig.tenants[0][0])
        ckey = _norm_containers(parsed.sig)
        tval = _norm_tenant_value(parsed.sig.tenants[0][1])
        positive_tenants_by_key.setdefault((fam, ckey, tval), []).append(parsed)
        if len(ckey) == 1 and fam == "commercial":
            pair_key = (ckey[0][1], tval)
            container_sets_by_pair.setdefault(pair_key, set()).add(ckey)
            positive_pairs_by_key.setdefault(pair_key, []).append(parsed)
    return (
        {key: tuple(supplier_rows) for key, supplier_rows in positive_tenants_by_key.items()},
        {key: tuple(supplier_rows) for key, supplier_rows in positive_pairs_by_key.items()},
        container_sets_by_pair,
    )


def _build_site_alias_index(
    visible_parsed_rows: list[_ParsedRow],
    extra_parsed_rows: Sequence[_ParsedRow] = (),
    *,
    allow_container_pair_rewrites: bool = True,
    allow_shorthand_rewrites: bool = True,
) -> _SiteAliasIndex:
    """Index positive alias targets from visible offices and negative evidence across all site rows."""
    all_parsed_rows = [*visible_parsed_rows, *extra_parsed_rows] if extra_parsed_rows else visible_parsed_rows
    accum = _new_negative_index_accum(all_parsed_rows)
    for parsed in all_parsed_rows:
        row_has_c_residue = any(_has_container_residue(vs) for vs in parsed.variant_sigs if not vs.has_pmb)
        negative_sigs = parsed.variant_sigs if len(parsed.variant_sigs) == 1 else (*parsed.variant_sigs, parsed.sig)
        for variant_sig in negative_sigs:
            _record_negative_sig_evidence(variant_sig, accum, force_container_residue=row_has_c_residue)
    positive_tenants, positive_pairs, container_sets_by_pair = _index_visible_positive_suppliers(visible_parsed_rows)
    return _SiteAliasIndex(
        positive_tenants_by_key=positive_tenants,
        positive_pair_suppliers_by_key=positive_pairs,
        all_tenants_by_container=accum.all_tenants_by_container,
        container_by_pair=_resolve_positive_container_pairs(
            container_sets_by_pair,
            accum.all_container_sets_by_pair,
            allow_container_pair_rewrites=allow_container_pair_rewrites,
        ),
        all_containers_by_pair={pair: frozenset(ckeys) for pair, ckeys in accum.all_container_sets_by_pair.items()},
        all_contained_tenants=frozenset(accum.all_contained_tenants),
        all_multi_container_members=frozenset(accum.all_multi_container_members),
        observed_tenants=accum.observed_tenants,
        container_residue_tenants=frozenset(accum.container_residue_tenants),
        ascending_endpoint_suppliers={
            key: frozenset(suppliers) for key, suppliers in accum.ascending_endpoint_suppliers.items()
        },
        uncontained_shorthand_prefixes_by_tenant={
            tval: frozenset(prefixes) for tval, prefixes in accum.shorthand_prefixes_by_tenant.items()
        },
        bare_tenants=accum.bare_tenants,
        extra_non_bare_containers=_collect_extra_non_bare_containers(extra_parsed_rows),
        allow_shorthand_rewrites=allow_shorthand_rewrites,
    )


def _is_ambiguous_mixed_container_variant(
    parsed: _ParsedRow,
    alias_key: tuple[Any, ...],
    site_ctx: _SiteFilterContext,
    *,
    allow_sibling_rewrites: bool,
) -> bool:
    if len({_norm_containers(variant_sig) for variant_sig in parsed.variant_sigs}) <= 1:
        return False
    if (
        not allow_sibling_rewrites
        or len(site_ctx.site_containers) != 1
        or site_ctx.has_site_container_residue
        or alias_key[0] != "tenant"
    ):
        return True
    sole_container = next(iter(site_ctx.site_containers))
    sole_val = sole_container[0][1] if len(sole_container) == 1 else None
    tval = alias_key[3]
    if alias_key[1] != "commercial":
        return False
    if (pair := _candidate_container_pair(tval, parsed.sig.has_compound_sep)) and (
        pair in site_ctx.site_index.all_containers_by_pair
    ):
        return True
    return sole_val is not None and bool(
        site_ctx.site_index.uncontained_shorthand_prefixes_by_tenant.get(tval, frozenset()) - {sole_val}
    )


def _append_veto_variants(
    veto_key: tuple[Any, ...],
    site_containers: frozenset[tuple[tuple[str, str], ...]],
    site_index: _SiteAliasIndex,
    check_keys: list[tuple[Any, ...]],
) -> None:
    if veto_key not in check_keys:
        check_keys.append(veto_key)
    if veto_key[0] != "tenant":
        return
    fam, ckey, tval = veto_key[1], veto_key[2], veto_key[3]
    if ckey and len(site_containers) == 1 and (bare_key := ("tenant", fam, (), tval)) not in check_keys:
        check_keys.append(bare_key)
    deglued = _norm_tenant_value(_deglue_num_token(tval))
    if deglued and deglued != tval:
        for derived_key in (
            ("tenant", fam, ckey, deglued),
            *((("tenant", fam, (), deglued),) if ckey and len(site_containers) == 1 else ()),
        ):
            if derived_key not in check_keys:
                check_keys.append(derived_key)
    probe_val = deglued or tval
    if h_cand := _candidate_hyphen_join(probe_val, False):
        residue_tenants = site_index.container_residue_tenants
        for scope in _projected_container_scopes(ckey, site_index):
            all_sibs = site_index.all_tenants_by_container.get(scope, ())
            if (
                h_cand[2] not in all_sibs
                or h_cand[0] in all_sibs
                or h_cand[1] in all_sibs
                or h_cand[0] in residue_tenants
                or h_cand[1] in residue_tenants
            ):
                continue
            for h_key in (
                ("tenant", fam, scope, h_cand[2]),
                *((("tenant", fam, (), h_cand[2]),) if scope and len(site_containers) == 1 else ()),
            ):
                if h_key not in check_keys:
                    check_keys.append(h_key)
    if fam == "commercial" and not ckey and (p_cand := _candidate_container_pair(probe_val, False)):
        for target_ckey in site_index.all_containers_by_pair.get(p_cand, ()):
            if (p_key := ("tenant", fam, target_ckey, p_cand[1])) not in check_keys:
                check_keys.append(p_key)


def _ambiguity_check_keys(
    parsed: _ParsedRow,
    alias_key: tuple[Any, ...],
    site_ctx: _SiteFilterContext,
    *,
    allow_sibling_rewrites: bool,
) -> list[tuple[Any, ...]]:
    candidate_keys = [alias_key]
    if not allow_sibling_rewrites:
        rewritten = _pass1_alias_key(parsed, site_ctx.site_index, allow_sibling_rewrites=True)
        if rewritten is not None and rewritten != alias_key:
            candidate_keys.append(rewritten)
    check_keys: list[tuple[Any, ...]] = []
    for candidate in candidate_keys:
        veto_key = candidate[:4] if candidate[0] == "tenant" else candidate
        _append_veto_variants(veto_key, site_ctx.site_containers, site_ctx.site_index, check_keys)
    return check_keys


def _resolve_pass1_effective_key(
    parsed: _ParsedRow,
    alias_key: tuple[Any, ...],
    site_ctx: _SiteFilterContext,
    *,
    allow_sibling_rewrites: bool,
) -> tuple[Any, ...] | None:
    check_keys = _ambiguity_check_keys(parsed, alias_key, site_ctx, allow_sibling_rewrites=allow_sibling_rewrites)
    is_explicit_floor_ambiguous = any(key in site_ctx.ambiguous_floor_aliases for key in check_keys)
    is_explicit_wing_ambiguous = any(key in site_ctx.ambiguous_wing_aliases for key in check_keys)
    if (is_explicit_floor_ambiguous and not parsed.sig.floors) or (is_explicit_wing_ambiguous and not parsed.sig.wings):
        return None
    if not allow_sibling_rewrites:
        if len(parsed.variant_sigs) > 1 and (
            len({variant_sig.floors for variant_sig in parsed.variant_sigs}) > 1
            or len({variant_sig.wings for variant_sig in parsed.variant_sigs}) > 1
        ):
            return None
        return (alias_key, parsed.sig.floors, parsed.sig.wings)
    is_floor_ambiguous = site_ctx.has_site_qualifier_residue or is_explicit_floor_ambiguous
    is_wing_ambiguous = site_ctx.has_site_qualifier_residue or is_explicit_wing_ambiguous
    if not (is_floor_ambiguous or is_wing_ambiguous):
        return alias_key
    has_mixed_floors = is_floor_ambiguous and len({variant_sig.floors for variant_sig in parsed.variant_sigs}) > 1
    has_mixed_wings = is_wing_ambiguous and len({variant_sig.wings for variant_sig in parsed.variant_sigs}) > 1
    if has_mixed_floors or has_mixed_wings:
        return None
    return (
        alias_key,
        parsed.sig.floors if is_floor_ambiguous else (),
        parsed.sig.wings if is_wing_ambiguous else (),
    )


def _build_pass1_clusters(
    site_ctx: _SiteFilterContext,
    *,
    allow_sibling_rewrites: bool = True,
) -> list[list[_ParsedRow]]:
    clusters: list[list[_ParsedRow]] = []
    cluster_indices_by_alias: dict[tuple[Any, ...], list[int]] = {}
    for parsed in site_ctx.parsed_rows:
        alias_key = _pass1_alias_key(parsed, site_ctx.site_index, allow_sibling_rewrites=allow_sibling_rewrites)
        if alias_key is None or _is_ambiguous_mixed_container_variant(
            parsed, alias_key, site_ctx, allow_sibling_rewrites=allow_sibling_rewrites
        ):
            clusters.append([parsed])
            continue
        effective_key = _resolve_pass1_effective_key(
            parsed, alias_key, site_ctx, allow_sibling_rewrites=allow_sibling_rewrites
        )
        if effective_key is None:
            clusters.append([parsed])
            continue
        is_placed = False
        for cluster_idx in cluster_indices_by_alias.get(effective_key, ()):
            anchor = clusters[cluster_idx][0]
            if (
                _is_score_compatible(anchor, parsed)
                and _can_symmetrically_merge_status(anchor, parsed)
                and all(_is_qualifier_compatible(existing, parsed) for existing in clusters[cluster_idx])
            ):
                clusters[cluster_idx].append(parsed)
                is_placed = True
                break
        if not is_placed:
            cluster_indices_by_alias.setdefault(effective_key, []).append(len(clusters))
            clusters.append([parsed])
    return _split_status_mixed_alias_clusters(clusters)


def _split_status_mixed_alias_clusters(clusters: list[list[_ParsedRow]]) -> list[list[_ParsedRow]]:
    """Keep incompatible status groups isolated while allowing active/unknown promotion."""
    refined_clusters: list[list[_ParsedRow]] = []
    for cluster in clusters:
        if len(cluster) <= 1:
            refined_clusters.append(cluster)
            continue
        ordered_members = sorted(cluster, key=_winner_sort_key)
        winner = ordered_members[0]
        kept_members = [winner]
        split_members: list[_ParsedRow] = []
        for member in ordered_members[1:]:
            if _can_merge_status(winner.status, member.status):
                kept_members.append(member)
            else:
                split_members.append(member)
        refined_clusters.append(kept_members)
        if split_members:
            refined_clusters.append(split_members)
    return refined_clusters


@dataclass(slots=True)
class _Pass2State:
    clusters: list[list[_ParsedRow]]
    reps: list[_ParsedRow]
    floors_by_cluster: list[set[str]]
    wings_by_cluster: list[set[str]]
    containers_by_cluster: list[set[tuple[tuple[str, str], ...]]]
    ambiguous_by_cluster: list[bool]
    residues_by_cluster: list[bool]
    absorbed_indices: set[int]
    site_containers: frozenset[tuple[tuple[str, str], ...]]
    site_index: _SiteAliasIndex
    ambiguous_floor_aliases: frozenset[tuple[Any, ...]]
    ambiguous_wing_aliases: frozenset[tuple[Any, ...]]
    has_site_qualifier_residue: bool
    has_site_container_residue: bool
    is_site_ambiguous: bool


def _can_absorb_state(state: _Pass2State, target_idx: int, src_idx: int) -> bool:
    target = state.reps[target_idx]
    src = state.reps[src_idx]
    if target.sig.has_pmb or src.sig.has_pmb:
        return False
    if state.ambiguous_by_cluster[target_idx] or state.ambiguous_by_cluster[src_idx]:
        return False
    if state.residues_by_cluster[target_idx] or state.residues_by_cluster[src_idx]:
        return False
    if not _is_score_compatible(target, src):
        return False
    if _has_qualifier_conflict(state.floors_by_cluster[target_idx], state.floors_by_cluster[src_idx]):
        return False
    if _has_qualifier_conflict(state.wings_by_cluster[target_idx], state.wings_by_cluster[src_idx]):
        return False
    if _has_pass2_container_conflict(
        _norm_containers(target.sig), state.containers_by_cluster[target_idx], state.containers_by_cluster[src_idx]
    ):
        return False
    if target.sig.is_placeholder_unit and not src.sig.is_placeholder_unit:
        return _can_merge_status(src.status, target.status)
    return _can_merge_status(target.status, src.status)


def _absorb_cluster(state: _Pass2State, target_idx: int, src_idx: int) -> None:
    state.clusters[target_idx].extend(state.clusters[src_idx])
    state.floors_by_cluster[target_idx].update(state.floors_by_cluster[src_idx])
    state.wings_by_cluster[target_idx].update(state.wings_by_cluster[src_idx])
    state.containers_by_cluster[target_idx].update(state.containers_by_cluster[src_idx])
    state.ambiguous_by_cluster[target_idx] = (
        state.ambiguous_by_cluster[target_idx] or state.ambiguous_by_cluster[src_idx]
    )
    state.residues_by_cluster[target_idx] = state.residues_by_cluster[target_idx] or state.residues_by_cluster[src_idx]
    state.absorbed_indices.add(src_idx)


def _has_conflicting_group_qualifiers(state: _Pass2State, indices: Sequence[int]) -> bool:
    nonempty_floors = [state.floors_by_cluster[idx] for idx in indices if state.floors_by_cluster[idx]]
    if len(nonempty_floors) > 1 and any(fl != nonempty_floors[0] for fl in nonempty_floors[1:]):
        return True
    nonempty_wings = [state.wings_by_cluster[idx] for idx in indices if state.wings_by_cluster[idx]]
    return len(nonempty_wings) > 1 and any(wg != nonempty_wings[0] for wg in nonempty_wings[1:])


def _has_shorthand_promotion_conflict(
    rep: _ParsedRow,
    family: str,
    raw_tval: str,
    sole_container_val: str | None,
    site_index: _SiteAliasIndex,
) -> bool:
    if hyphen_cand := _candidate_hyphen_join(rep.sig.tenants[0][1], rep.sig.has_compound_sep):
        bare_sibs = site_index.all_tenants_by_container.get((), set())
        self_token = f"{hyphen_cand[0]}-{hyphen_cand[1]}"
        if (
            hyphen_cand[2] in bare_sibs
            and hyphen_cand[0] not in bare_sibs
            and hyphen_cand[1] not in bare_sibs
            and not _has_other_ascending_supplier(site_index, (), hyphen_cand[0], self_token)
            and not _has_other_ascending_supplier(site_index, (), hyphen_cand[1], self_token)
        ):
            return True
    if family != "commercial":
        return False
    pair_cand = _candidate_container_pair(raw_tval, rep.sig.has_compound_sep)
    if pair_cand is not None and pair_cand in site_index.all_containers_by_pair:
        return True
    return sole_container_val is not None and bool(
        site_index.uncontained_shorthand_prefixes_by_tenant.get(raw_tval, frozenset()) - {sole_container_val}
    )


def _has_pass2_qualifier_veto(
    state: _Pass2State,
    src_idx: int,
    target_idx: int,
    veto_keys: tuple[tuple[Any, ...], ...],
) -> bool:
    is_explicit_floor_ambiguous = any(key in state.ambiguous_floor_aliases for key in veto_keys)
    if is_explicit_floor_ambiguous and not (state.floors_by_cluster[src_idx] and state.floors_by_cluster[target_idx]):
        return True
    is_floor_ambiguous = state.has_site_qualifier_residue or is_explicit_floor_ambiguous
    if is_floor_ambiguous and (
        state.floors_by_cluster[src_idx] != state.floors_by_cluster[target_idx]
        or any(
            len(member.variant_sigs) > 1 and len({vs.floors for vs in member.variant_sigs}) > 1
            for member in (*state.clusters[src_idx], *state.clusters[target_idx])
        )
    ):
        return True
    is_explicit_wing_ambiguous = any(key in state.ambiguous_wing_aliases for key in veto_keys)
    if is_explicit_wing_ambiguous and not (state.wings_by_cluster[src_idx] and state.wings_by_cluster[target_idx]):
        return True
    is_wing_ambiguous = state.has_site_qualifier_residue or is_explicit_wing_ambiguous
    return is_wing_ambiguous and (
        state.wings_by_cluster[src_idx] != state.wings_by_cluster[target_idx]
        or any(
            len(member.variant_sigs) > 1 and len({vs.wings for vs in member.variant_sigs}) > 1
            for member in (*state.clusters[src_idx], *state.clusters[target_idx])
        )
    )


def _fold_tenant_into_container_tenant(state: _Pass2State) -> None:
    """Fold bare-container suites into a unique container+same-suite cluster when only one container exists."""
    if (
        len(state.site_containers) != 1
        or state.has_site_container_residue
        or not state.site_index.allow_shorthand_rewrites
    ):
        return
    sole_container = next(iter(state.site_containers))
    sole_container_val = sole_container[0][1] if len(sole_container) == 1 else None
    targets_by_tenant: dict[tuple[str, str], list[int]] = {}
    for idx, rep in enumerate(state.reps):
        if (
            idx in state.absorbed_indices
            or not rep.sig.containers
            or len(rep.sig.tenants) != 1
            or rep.sig.is_placeholder_unit
            or rep.sig.other_parts
        ):
            continue
        tenant_key = (_tenant_family(rep.sig.tenants[0][0]), _norm_tenant_value(rep.sig.tenants[0][1]))
        targets_by_tenant.setdefault(tenant_key, []).append(idx)
    if not targets_by_tenant:
        return
    sources_by_target: dict[int, list[int]] = {}
    for idx, rep in enumerate(state.reps):
        if (
            idx in state.absorbed_indices
            or rep.is_bare
            or rep.sig.containers
            or len(rep.sig.tenants) != 1
            or rep.sig.is_placeholder_unit
            or rep.sig.other_parts
        ):
            continue
        family = _tenant_family(rep.sig.tenants[0][0])
        raw_tval = _norm_tenant_value(rep.sig.tenants[0][1])
        if _has_shorthand_promotion_conflict(rep, family, raw_tval, sole_container_val, state.site_index):
            continue
        matching_indices = [
            target_idx for target_idx in targets_by_tenant.get((family, raw_tval), ()) if target_idx != idx
        ]
        if len(matching_indices) != 1:
            continue
        target_idx = matching_indices[0]
        pass2_veto_keys: list[tuple[Any, ...]] = []
        for base_key in (("tenant", family, (), raw_tval), ("tenant", family, sole_container, raw_tval)):
            _append_veto_variants(base_key, state.site_containers, state.site_index, pass2_veto_keys)
        if not _has_pass2_qualifier_veto(state, idx, target_idx, tuple(pass2_veto_keys)):
            sources_by_target.setdefault(target_idx, []).append(idx)
    for target_idx, source_indices in sources_by_target.items():
        if _has_conflicting_group_qualifiers(state, [target_idx, *source_indices]):
            continue
        for src_idx in source_indices:
            if _can_absorb_state(state, target_idx, src_idx):
                _absorb_cluster(state, target_idx, src_idx)


def _has_visible_container_competitor(
    state: _Pass2State,
    src_idx: int,
    target_idx: int,
    src_container: tuple[str, str],
) -> bool:
    return any(
        other_idx not in state.absorbed_indices
        and other_idx not in {src_idx, target_idx}
        and not other_rep.is_bare
        and any(
            _has_overlapping_container(_norm_containers(variant_sig), src_container)
            for variant_sig in (
                other_rep.variant_sigs if len(other_rep.variant_sigs) == 1 else (*other_rep.variant_sigs, other_rep.sig)
            )
        )
        for other_idx, other_rep in enumerate(state.reps)
    )


def _fold_container_into_tenant(state: _Pass2State) -> None:
    """Fold a container-only row into a unique suite when every other non-bare office has a disjoint container."""
    container_only_indices: list[int] = []
    tenants_by_container: dict[tuple[tuple[str, str], ...], list[int]] = {}
    for idx, rep in enumerate(state.reps):
        if idx in state.absorbed_indices or not rep.sig.containers:
            continue
        if rep.sig.tenants and not rep.sig.is_placeholder_unit:
            tenants_by_container.setdefault(_norm_containers(rep.sig), []).append(idx)
        elif (
            not rep.is_bare
            and len(rep.sig.containers) == 1
            and not rep.sig.tenants
            and not rep.sig.is_placeholder_unit
            and not rep.sig.floors
            and not rep.sig.wings
            and not rep.sig.other_parts
        ):
            container_only_indices.append(idx)
    if not container_only_indices or not tenants_by_container:
        return
    for idx in container_only_indices:
        rep = state.reps[idx]
        if idx in state.absorbed_indices:
            continue
        ckey = _norm_containers(rep.sig)
        src_container = ckey[0]
        if "-" in src_container[1]:
            pair_cand = _candidate_container_pair(src_container[1], rep.sig.has_compound_sep)
            if pair_cand is not None and pair_cand in state.site_index.all_containers_by_pair:
                continue
        matching_indices = [target_idx for target_idx in tenants_by_container.get(ckey, ()) if target_idx != idx]
        if len(matching_indices) != 1:
            continue
        target_idx = matching_indices[0]
        if _has_visible_container_competitor(state, idx, target_idx, src_container):
            continue
        if any(_has_overlapping_container(ec, src_container) for ec in state.site_index.extra_non_bare_containers):
            continue
        superset_tenants = {
            tval
            for row_ckey, tvals in state.site_index.all_tenants_by_container.items()
            if row_ckey and _has_overlapping_container(row_ckey, src_container)
            for tval in tvals
        }
        if len(superset_tenants) <= 1 and _can_absorb_state(state, target_idx, idx):
            _absorb_cluster(state, target_idx, idx)


def _fold_floor_into_tenant(state: _Pass2State) -> None:
    """Fold a floor-only row only when it and one suite are the sole non-bare clusters at the site."""
    if state.is_site_ambiguous:
        return
    non_bare_indices = [
        idx for idx, rep in enumerate(state.reps) if idx not in state.absorbed_indices and not rep.is_bare
    ]
    if len(non_bare_indices) != 2:
        return
    tenant_indices = [
        idx for idx in non_bare_indices if state.reps[idx].sig.tenants and not state.reps[idx].sig.is_placeholder_unit
    ]
    if len(tenant_indices) != 1:
        return
    target_idx = tenant_indices[0]
    floor_idx = non_bare_indices[1] if non_bare_indices[0] == target_idx else non_bare_indices[0]
    floor_rep = state.reps[floor_idx]
    if (
        floor_rep.sig.containers
        or floor_rep.sig.tenants
        or floor_rep.sig.wings
        or floor_rep.sig.other_parts
        or not floor_rep.sig.floors
    ):
        return
    if _can_absorb_state(state, target_idx, floor_idx):
        _absorb_cluster(state, target_idx, floor_idx)


def _fold_bare_into_single_cluster(state: _Pass2State) -> None:
    """Fold a canonical bare row only when a single non-bare, non-PMB cluster survives at the site."""
    if state.is_site_ambiguous:
        return
    non_bare_indices = [
        idx for idx, rep in enumerate(state.reps) if idx not in state.absorbed_indices and not rep.is_bare
    ]
    if len(non_bare_indices) != 1:
        return
    target_idx = non_bare_indices[0]
    target_rep = state.reps[target_idx]
    if target_rep.sig.is_placeholder_unit and _has_concrete_unit_parts(target_rep.sig):
        return
    for idx, rep in enumerate(state.reps):
        if idx in state.absorbed_indices or idx == target_idx or not rep.is_bare:
            continue
        if _can_absorb_state(state, target_idx, idx):
            _absorb_cluster(state, target_idx, idx)


def _fold_pass2_subsumptions(
    clusters: list[list[_ParsedRow]],
    site_ctx: _SiteFilterContext,
) -> list[list[_ParsedRow]]:
    """Apply unambiguous 1:1 specificity subsumptions across clusters at one site."""
    if len(clusters) <= 1:
        return clusters
    reps = [cluster[0] if len(cluster) == 1 else min(cluster, key=_winner_sort_key) for cluster in clusters]
    state = _Pass2State(
        clusters=clusters,
        reps=reps,
        floors_by_cluster=[{fl for member in cluster for fl in member.sig.floors} for cluster in clusters],
        wings_by_cluster=[{wg for member in cluster for wg in member.sig.wings} for cluster in clusters],
        containers_by_cluster=[
            {_norm_containers(vs) for member in cluster for vs in member.variant_sigs if vs.containers}
            for cluster in clusters
        ],
        ambiguous_by_cluster=[
            _has_unresolved_ascending_hyphen(reps[idx].sig)
            or any(
                _is_ambiguous_range_or_compound(member.sig) or _has_internal_container_conflict(member.variant_sigs)
                for member in cluster
            )
            for idx, cluster in enumerate(clusters)
        ],
        residues_by_cluster=[
            any(bool(member.sig.residue) or member.sig.has_conflicting_residue for member in cluster)
            for cluster in clusters
        ],
        absorbed_indices=set(),
        site_containers=site_ctx.site_containers,
        site_index=site_ctx.site_index,
        ambiguous_floor_aliases=site_ctx.ambiguous_floor_aliases,
        ambiguous_wing_aliases=site_ctx.ambiguous_wing_aliases,
        has_site_qualifier_residue=site_ctx.has_site_qualifier_residue,
        has_site_container_residue=site_ctx.has_site_container_residue,
        is_site_ambiguous=site_ctx.is_site_ambiguous,
    )
    _fold_tenant_into_container_tenant(state)
    _fold_container_into_tenant(state)
    _fold_floor_into_tenant(state)
    _fold_bare_into_single_cluster(state)
    return [cluster for idx, cluster in enumerate(clusters) if idx not in state.absorbed_indices]


@dataclass(frozen=True, slots=True)
class _SiteFilterContext:
    parsed_rows: list[_ParsedRow]
    site_index: _SiteAliasIndex
    site_containers: frozenset[tuple[tuple[str, str], ...]]
    is_site_ambiguous: bool
    ambiguous_floor_aliases: frozenset[tuple[Any, ...]]
    ambiguous_wing_aliases: frozenset[tuple[Any, ...]]
    has_site_qualifier_residue: bool = False
    has_site_container_residue: bool = False


def _enrich_visible_rows_from_ambiguity(
    parsed_rows: list[_ParsedRow],
    extra_ambiguity_group: Sequence[tuple[int, dict[str, Any], str, str]],
) -> tuple[list[_ParsedRow], list[_ParsedRow]]:
    visible_keys = {parsed.address_key for parsed in parsed_rows}
    same_key_sigs_by_key: dict[str, list[_UnitSignature]] = {}
    extra_parsed_rows: list[_ParsedRow] = []
    for idx, address_row, ak, sk in extra_ambiguity_group:
        parsed_extra = _parse_site_row(idx, address_row, ak, sk)
        if ak in visible_keys:
            same_key_sigs_by_key.setdefault(ak, []).extend(parsed_extra.variant_sigs)
        else:
            extra_parsed_rows.append(parsed_extra)
    if not same_key_sigs_by_key:
        return parsed_rows, extra_parsed_rows
    enriched_rows: list[_ParsedRow] = []
    for parsed in parsed_rows:
        extra_sigs = same_key_sigs_by_key.get(parsed.address_key)
        merged_sig = _merge_sig_qualifiers(parsed.sig, extra_sigs) if extra_sigs else parsed.sig
        if not extra_sigs:
            enriched_rows.append(parsed)
            continue
        enriched_rows.append(
            _ParsedRow(
                index=parsed.index,
                row=parsed.row,
                address_key=parsed.address_key,
                site_key=parsed.site_key,
                sig=merged_sig,
                variant_sigs=(*parsed.variant_sigs, *extra_sigs),
                is_bare=_is_row_bare(parsed.address_key, parsed.site_key, merged_sig),
                calibrated_score=parsed.calibrated_score,
                is_calibrated=parsed.is_calibrated,
                is_inferred=parsed.is_inferred,
                status=parsed.status,
            )
        )
    return enriched_rows, extra_parsed_rows


def _projected_container_scopes(
    v_ckey: tuple[tuple[str, str], ...],
    site_index: _SiteAliasIndex,
) -> tuple[tuple[tuple[str, str], ...], ...]:
    if not v_ckey:
        return ((), *(ckey for ckey in site_index.all_tenants_by_container if ckey))
    scopes: list[tuple[tuple[str, str], ...]] = [v_ckey]
    if len(v_ckey) > 1:
        scopes.extend((single_container,) for single_container in v_ckey)
    scopes.append(())
    return tuple(scopes)


def _add_scoped_hyphen_veto_keys(
    fam: str,
    raw_unit_val: str,
    scopes: Sequence[tuple[tuple[str, str], ...]],
    site_index: _SiteAliasIndex,
    keys: set[tuple[Any, ...]],
) -> None:
    hyphen_cand = _candidate_hyphen_join(raw_unit_val, False)
    if hyphen_cand is None:
        return
    residue_tenants = site_index.container_residue_tenants
    for scope in scopes:
        scope_sibs = site_index.all_tenants_by_container.get(scope, set())
        if (
            hyphen_cand[2] in scope_sibs
            and hyphen_cand[0] not in scope_sibs
            and hyphen_cand[1] not in scope_sibs
            and not (residue_tenants and (hyphen_cand[0] in residue_tenants or hyphen_cand[1] in residue_tenants))
        ):
            keys.add(("tenant", fam, scope, hyphen_cand[2]))


def _add_tenant_rewritten_veto_keys(
    variant_sig: _UnitSignature,
    v_ckey: tuple[tuple[str, str], ...],
    site_index: _SiteAliasIndex,
    keys: set[tuple[Any, ...]],
) -> None:
    if not variant_sig.other_parts:
        scopes = _projected_container_scopes(v_ckey, site_index)
        resolved_tenants = _resolve_negative_tenants(
            (*variant_sig.tenants, *variant_sig.unparsed_tenants),
            site_index.observed_tenants,
            include_all_ascending=True,
        )
        for t_prefix, tval in resolved_tenants:
            fam = _tenant_family(t_prefix)
            _add_scoped_hyphen_veto_keys(fam, tval, scopes, site_index, keys)
            if fam != "commercial":
                continue
            if pair_cand := _candidate_container_pair(tval, False):
                keys.update(
                    ("tenant", fam, target_ckey, pair_cand[1])
                    for target_ckey in site_index.all_containers_by_pair.get(pair_cand, ())
                )
            for _, c_val in v_ckey:
                if len(c_val) == 1 and c_val.isalpha() and tval[0].isdigit():
                    keys.add(("tenant", "commercial", (), f"{c_val}{tval}"))
                if c_val:
                    keys.add(("tenant", "commercial", (), f"{c_val}-{tval}"))
    for _, raw_cval in variant_sig.containers:
        if "-" in raw_cval and (pair_cand := _candidate_container_pair(raw_cval, False)):
            keys.update(
                ("tenant", "commercial", target_ckey, pair_cand[1])
                for target_ckey in site_index.all_containers_by_pair.get(pair_cand, ())
            )


def _variant_qualifier_veto_keys(
    variant_sig: _UnitSignature,
    site_index: _SiteAliasIndex,
) -> set[tuple[Any, ...]]:
    keys: set[tuple[Any, ...]] = set(_qualifier_veto_keys(variant_sig, site_index.observed_tenants))
    v_ckey = _norm_containers(variant_sig)
    _add_tenant_rewritten_veto_keys(variant_sig, v_ckey, site_index, keys)
    projected_keys: set[tuple[Any, ...]] = {
        ("tenant", vkey[1], (), vkey[3]) for vkey in keys if vkey[0] == "tenant" and vkey[2]
    }
    projected_keys.update(
        ("tenant", vkey[1], (single_container,), vkey[3])
        for vkey in keys
        if vkey[0] == "tenant" and len(vkey[2]) > 1
        for single_container in vkey[2]
    )
    if not v_ckey:
        projected_keys.update(
            ("tenant", vkey[1], target_ckey, vkey[3])
            for vkey in keys
            if vkey[0] == "tenant" and not vkey[2]
            for target_ckey, tvals in site_index.all_tenants_by_container.items()
            if target_ckey and vkey[3] in tvals
        )
    return keys | projected_keys


def _ambiguous_qualifier_aliases(
    all_parsed_rows: Sequence[_ParsedRow],
    site_index: _SiteAliasIndex,
    *,
    allow_sibling_rewrites: bool,
) -> tuple[frozenset[tuple[Any, ...]], frozenset[tuple[Any, ...]]]:
    floors_by_alias: dict[tuple[Any, ...], set[str]] = {}
    wings_by_alias: dict[tuple[Any, ...], set[str]] = {}
    for parsed in all_parsed_rows:
        if not parsed.sig.floors and not parsed.sig.wings:
            continue
        veto_keys: set[tuple[Any, ...]] = set()
        if (akey := _pass1_alias_key(parsed, site_index, allow_sibling_rewrites=allow_sibling_rewrites)) is not None:
            base_key = akey[:4] if akey[0] == "tenant" else akey
            veto_keys.add(base_key)
            if base_key[0] == "tenant" and base_key[2]:
                veto_keys.add(("tenant", base_key[1], (), base_key[3]))
        for variant_sig in parsed.variant_sigs:
            if variant_sig.has_pmb:
                continue
            for vkey in _variant_qualifier_veto_keys(variant_sig, site_index):
                veto_keys.add(vkey)
                if variant_sig.floors:
                    floors_by_alias.setdefault(vkey, set()).update(variant_sig.floors)
                if variant_sig.wings:
                    wings_by_alias.setdefault(vkey, set()).update(variant_sig.wings)
        for vkey in veto_keys:
            if parsed.sig.floors:
                floors_by_alias.setdefault(vkey, set()).update(parsed.sig.floors)
            if parsed.sig.wings:
                wings_by_alias.setdefault(vkey, set()).update(parsed.sig.wings)
    return (
        frozenset(akey for akey, floor_vals in floors_by_alias.items() if len(floor_vals) > 1),
        frozenset(akey for akey, wing_vals in wings_by_alias.items() if len(wing_vals) > 1),
    )


def _site_residue_flags(all_parsed_rows: Sequence[_ParsedRow]) -> tuple[bool, bool, bool]:
    return _compute_site_residue_flags(
        [
            parsed.variant_sigs if len(parsed.variant_sigs) == 1 else (*parsed.variant_sigs, parsed.sig)
            for parsed in all_parsed_rows
        ]
    )


def _has_hidden_non_bare_office(
    enriched_rows: Sequence[_ParsedRow],
    extra_parsed_rows: Sequence[_ParsedRow],
    site_index: _SiteAliasIndex,
    *,
    allow_sibling_rewrites: bool,
) -> bool:
    if not extra_parsed_rows:
        return False
    visible_non_bare_keys = {
        (
            _pass1_alias_key(parsed, site_index, allow_sibling_rewrites=allow_sibling_rewrites)
            or ("raw", parsed.address_key),
            parsed.variant_sigs[0].floors,
            parsed.variant_sigs[0].wings,
        )
        for parsed in enriched_rows
        if not parsed.is_bare and not _is_row_bare(parsed.address_key, parsed.site_key, parsed.variant_sigs[0])
    }
    return any(
        _has_hidden_extra_unit_variant(hidden.variant_sigs, is_bare=hidden.is_bare)
        or (
            not hidden.is_bare
            and (
                _pass1_alias_key(hidden, site_index, allow_sibling_rewrites=allow_sibling_rewrites)
                or ("raw", hidden.address_key),
                hidden.variant_sigs[0].floors,
                hidden.variant_sigs[0].wings,
            )
            not in visible_non_bare_keys
        )
        for hidden in extra_parsed_rows
    )


def _site_pre_filter_context(
    parsed_rows: list[_ParsedRow],
    extra_ambiguity_group: Sequence[tuple[int, dict[str, Any], str, str]],
    *,
    allow_sibling_rewrites: bool,
) -> _SiteFilterContext:
    """Compute pre-filter site ambiguity, alias index, and fail-closed residue vetoes."""
    enriched_rows, extra_parsed_rows = _enrich_visible_rows_from_ambiguity(parsed_rows, extra_ambiguity_group)
    all_parsed_rows = enriched_rows + extra_parsed_rows if extra_parsed_rows else enriched_rows
    has_site_qualifier_residue, has_site_container_residue, has_site_multi_unit = _site_residue_flags(all_parsed_rows)
    site_index = _build_site_alias_index(
        enriched_rows,
        extra_parsed_rows,
        allow_container_pair_rewrites=not has_site_container_residue and not has_site_multi_unit,
        allow_shorthand_rewrites=not has_site_multi_unit,
    )
    site_containers = frozenset(
        _norm_containers(variant_sig)
        for parsed in all_parsed_rows
        for variant_sig in parsed.variant_sigs
        if variant_sig.containers
    )
    ambiguous_floors, ambiguous_wings = _ambiguous_qualifier_aliases(
        all_parsed_rows, site_index, allow_sibling_rewrites=allow_sibling_rewrites
    )
    is_site_ambiguous = _has_hidden_non_bare_office(
        enriched_rows, extra_parsed_rows, site_index, allow_sibling_rewrites=allow_sibling_rewrites
    )
    return _SiteFilterContext(
        enriched_rows,
        site_index,
        site_containers,
        is_site_ambiguous,
        ambiguous_floors,
        ambiguous_wings,
        has_site_qualifier_residue,
        has_site_container_residue,
    )


def _plan_site_group_python(
    site_group: Sequence[SiteIdentityEntry],
    *,
    allow_specificity_fold: bool,
    extra_ambiguity_group: Sequence[SiteIdentityEntry] = (),
) -> list[list[int]]:
    if len(site_group) == 1:
        return [[site_group[0][0]]]
    parsed_rows = [_parse_site_row(idx, address_row, ak, sk) for idx, address_row, ak, sk in site_group]
    site_ctx = _site_pre_filter_context(
        parsed_rows, extra_ambiguity_group, allow_sibling_rewrites=allow_specificity_fold
    )
    clusters = _build_pass1_clusters(site_ctx, allow_sibling_rewrites=allow_specificity_fold)
    if allow_specificity_fold and not site_ctx.is_site_ambiguous:
        clusters = _fold_pass2_subsumptions(clusters, site_ctx)
    return [
        [member.index for member in (cluster if len(cluster) == 1 else sorted(cluster, key=_winner_sort_key))]
        for cluster in clusters
    ]


def _merge_planned_sites(
    site_entries: Sequence[tuple[str, list[SiteIdentityEntry]]],
    planned_by_site: Sequence[Sequence[Sequence[int]]],
    *,
    default_npi: int | None,
) -> tuple[list[dict[str, Any]], dict[tuple[int, str], tuple[str, ...]], set[int]]:
    merged_locations: list[dict[str, Any]] = []
    merged_by_office: dict[tuple[int, str], tuple[str, ...]] = {}
    collapsed_indices: set[int] = set()
    for (_, site_group), site_clusters in zip(site_entries, planned_by_site, strict=True):
        entry_by_index = {entry[0]: entry for entry in site_group}
        for member_indices in site_clusters:
            if len(member_indices) <= 1:
                continue
            collapsed_indices.update(member_indices)
            ordered_members = [(entry_by_index[idx][1], entry_by_index[idx][2]) for idx in member_indices]
            merged_location, merged_keys = _merge_ordered_collapsed_members(ordered_members, default_npi=default_npi)
            merged_locations.append(merged_location)
            if len(merged_keys) <= 1:
                continue
            resolved_npi = _resolved_row_npi(merged_location, default_npi)
            if resolved_npi is not None:
                merged_by_office[(resolved_npi, merged_keys[0])] = merged_keys
    return merged_locations, merged_by_office, collapsed_indices


def collapse_same_site_addresses(
    addresses: Sequence[dict[str, Any]],
    *,
    npi: int | None = None,
    allow_specificity_fold: bool = True,
    ambiguity_rows: Sequence[dict[str, Any]] | None = None,
    is_ranked: bool = False,
) -> tuple[list[dict[str, Any]], dict[tuple[int, str], tuple[str, ...]]]:
    """Collapse proven equivalent offices and optional 1:1 bare/floor rows at the same site key."""
    if len(addresses) <= 1:
        return list(addresses), {}

    eligible_by_site, ambiguity_by_site = partition_multi_site_candidates(
        addresses, ambiguity_rows, _site_collapse_identity
    )
    if not eligible_by_site:
        return list(addresses), {}

    site_entries = list(eligible_by_site.items())
    planned_by_site = plan_multi_site_groups(
        site_entries,
        ambiguity_by_site,
        allow_specificity_fold=allow_specificity_fold,
        python_site_planner=_plan_site_group_python,
    )
    if not any(len(cluster) > 1 for site_clusters in planned_by_site for cluster in site_clusters):
        return list(addresses), {}

    merged_locations, merged_by_office, collapsed_indices = _merge_planned_sites(
        site_entries, planned_by_site, default_npi=npi
    )
    if not merged_by_office:
        return list(addresses), {}
    unchanged_locations = [location for idx, location in enumerate(addresses) if idx not in collapsed_indices]
    return merge_ranked_collapsed_rows(unchanged_locations, merged_locations, is_ranked=is_ranked), merged_by_office
