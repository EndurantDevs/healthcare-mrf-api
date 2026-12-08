# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Deterministic read-only Stage-2 NPPES NPI resolution for PHP KC medical and dental clinicians."""

from __future__ import annotations

import re
from collections import defaultdict
from itertools import batched, zip_longest
from typing import Any

from db.plan_release_storage import storage_identifier, storage_relation
from process.clinician_name_matching import (
    ClinicianName,
    classify_clinician_name,
    clean_name_tokens,
    clean_surname_tokens,
    compound_lookup_tokens,
    is_edit_distance_le_one,
    is_sibling_middle_compatible,
    is_surname_group_compatible,
    meaningful_surname_tokens,
    prepare_clinician_name,
    select_office_clinician,
    select_unique_with_sex_tiebreak,
)
from process.ext import address_fast
from process.provider_directory_generic_source_policy import (
    _FACTORY,
    _PUBLISHER,
    source_readonly_transaction,
)
from process.provider_directory_projection_stage import _copy_driver

_DENTAL_TAXONOMY_PREFIXES = ("122", "124Q", "126")
_DENTAL_EXACT_TAXONOMIES = frozenset({"204E00000X"})
_TOLL_FREE_PREFIXES = frozenset({"800", "888", "877", "866", "855", "844", "833"})
_ADDRESS_BATCH_SIZE = 2000
_NPI_BATCH_SIZE = 2000
_SURNAME_BATCH_SIZE = 5000
_ZIP_BATCH_SIZE = 200
_CREDENTIAL_SUFFIX_RE = re.compile(
    r"(?:(?:,\s*|\s+)\b(?:M\.?D\.?|D\.?O\.?|D\.?D\.?S\.?|D\.?M\.?D\.?|A\.?P\.?R\.?N\.?|A\.?R\.?N\.?P\.?|"
    r"N\.?P\.?|P\.?A\.?-?C?|O\.?D\.?|D\.?P\.?M\.?|D\.?C\.?|P\.?H\.?D\.?|P\.?S\.?Y\.?D\.?)\b\.?)+$",
    re.I,
)
_ACTIVE_TYPE1_SQL = (
    "n.entity_type_code = 1 "
    "AND (n.npi_deactivation_date IS NULL OR "
    "(n.npi_reactivation_date IS NOT NULL AND n.npi_reactivation_date >= n.npi_deactivation_date))"
)
_NPI_PERSON_COLUMNS = (
    "n.npi::text AS npi, "
    "n.provider_last_name, n.provider_first_name, n.provider_middle_name, "
    "n.provider_other_last_name, n.provider_other_first_name, n.provider_other_middle_name, "
    "n.provider_sex_code, n.search_taxonomy_codes, n.provider_credential_text"
)
_NPI_GROUP_BY_COLUMNS = (
    "n.npi, n.provider_last_name, n.provider_first_name, n.provider_middle_name, "
    "n.provider_other_last_name, n.provider_other_first_name, n.provider_other_middle_name, "
    "n.provider_sex_code, n.search_taxonomy_codes, n.provider_credential_text"
)
_DIRECT_OFFICE_TIERS = frozenset(
    {
        "tier_1a_address_key",
        "tier_1b_premise_key",
        "tier_1a_compound_last",
        "tier_1b_compound_last",
    }
)


def _strip_credentials(raw_part: str) -> str:
    trimmed = str(raw_part or "").strip(" ,")
    stripped = _CREDENTIAL_SUFFIX_RE.sub("", trimmed).strip(" ,")
    return stripped or trimmed


def prepare_phpkc_clinician_name(clinician_by_field: dict[str, Any]) -> ClinicianName:
    """Prepare normalized surname and given tokens from PHP KC clinician fields."""
    last_name = _strip_credentials(str(clinician_by_field.get("ProviderLastName") or ""))
    first_name = _strip_credentials(str(clinician_by_field.get("ProviderFirstName") or ""))
    return prepare_clinician_name(last_name, first_name)


def is_dental_nppes_candidate(candidate_by_field: dict[str, Any]) -> bool:
    """Return True when an NPPES Type 1 row carries a dental taxonomy or DDS/DMD credential."""
    if "is_dental" in candidate_by_field:
        return bool(candidate_by_field["is_dental"])
    taxonomies = candidate_by_field.get("search_taxonomy_codes") or candidate_by_field.get("tax") or ()
    for code in taxonomies:
        code_text = str(code)
        if code_text.startswith(_DENTAL_TAXONOMY_PREFIXES) or code_text in _DENTAL_EXACT_TAXONOMIES:
            return True
    cred_normalized = re.sub(r"\.", "", str(candidate_by_field.get("provider_credential_text") or "").upper())
    cred_tokens = set(re.findall(r"[A-Z0-9]+", cred_normalized))
    return bool(cred_tokens & {"DDS", "DMD"})


def _office_address_tuple(office_by_field: dict[str, Any]) -> tuple[str, str, str, str, str]:
    return (
        str(office_by_field.get("Address1") or "").strip(),
        str(office_by_field.get("Address2") or "").strip(),
        str(office_by_field.get("City") or "").strip(),
        str(office_by_field.get("State") or "").strip().upper(),
        str(office_by_field.get("Zip") or "").strip()[:5],
    )


def compute_office_address_keys(offices_by_id: dict[str, dict[str, Any]]) -> dict[str, tuple[str | None, str | None]]:
    """Compute canonical address_key and premise_key UUID strings once per street-addressed office."""
    eligible_addrs = list(
        dict.fromkeys(
            addr_tuple
            for office in offices_by_id.values()
            if (addr_tuple := _office_address_tuple(office))[0] and addr_tuple[2] and addr_tuple[3]
        )
    )
    keys_by_addr: dict[tuple[str, str, str, str, str], tuple[str | None, str | None]] = {}
    if eligible_addrs:
        canonical_entries = address_fast.canonicalize_batch((*addr_tuple, "US") for addr_tuple in eligible_addrs)
        for addr_tuple, canonical in zip(eligible_addrs, canonical_entries, strict=True):
            keys_by_addr[addr_tuple] = (canonical["address_key"], canonical["premise_key"])
    return {
        office_id: keys_by_addr.get(_office_address_tuple(office), (None, None))
        for office_id, office in offices_by_id.items()
    }


def _clean_phone10(raw_phone: str) -> str:
    digits = re.sub(r"\D", "", raw_phone or "")[-10:]
    if len(digits) != 10 or digits[:3] in _TOLL_FREE_PREFIXES:
        return ""
    return digits


def _clinician_phones(office_by_field: dict[str, Any], clinician_by_field: dict[str, Any]) -> tuple[str, ...]:
    phones: list[str] = []
    for raw_phone in (clinician_by_field.get("Phone") or "", office_by_field.get("ContactPhone") or ""):
        cleaned = _clean_phone10(str(raw_phone))
        if cleaned and cleaned not in phones:
            phones.append(cleaned)
    return tuple(phones)


def _office_decision_key(office_id: str, clinician_by_field: dict[str, Any]) -> tuple[str, str, str, str, bool]:
    return (
        office_id,
        str(clinician_by_field.get("ProviderLastName") or ""),
        str(clinician_by_field.get("ProviderFirstName") or ""),
        str(clinician_by_field.get("ProviderSex") or "").upper(),
        bool(clinician_by_field.get("IsDentalOnly")),
    )


def _split_office_pools(
    candidates: list[dict[str, Any]], *, is_dental_only: bool
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    if not is_dental_only:
        return candidates, []
    dental_cands = [cand for cand in candidates if is_dental_nppes_candidate(cand)]
    supp_cands = [cand for cand in candidates if not is_dental_nppes_candidate(cand)]
    return dental_cands, supp_cands


def _match_office_pool(
    name: ClinicianName,
    sex_filter: str,
    all_cands: list[dict[str, Any]],
    *,
    is_dental_only: bool,
    prefix: str,
) -> tuple[str | None, str, dict[str, Any] | None]:
    primary_cands, supp_cands = _split_office_pools(all_cands, is_dental_only=is_dental_only)
    selection = select_office_clinician(name, primary_cands, sex=sex_filter, exact_only=supp_cands)
    if selection.ambiguous:
        return None, "office_ambiguous", None
    if selection.candidate is None:
        return None, "unmatched", None
    chosen_npi = selection.candidate["npi"]
    if supp_cands and any(cand["npi"] == chosen_npi for cand in supp_cands):
        suffix = "supplemental_office"
    elif selection.rule == "exact":
        suffix = "address_key" if prefix == "tier_1a" else "premise_key"
    else:
        suffix = selection.rule
    return chosen_npi, f"{prefix}_{suffix}", selection.candidate


def _ak_candidates(
    office_id: str,
    keys_by_office: dict[str, tuple[str | None, str | None]],
    ref_by_kind: dict[str, Any],
) -> list[dict[str, Any]]:
    addr_key, _ = keys_by_office[office_id]
    if not addr_key:
        return []
    candidates = list(ref_by_kind["cands_by_ak"].get(addr_key, ()))
    if target_ak := ref_by_kind["alias_by_ak"].get(addr_key):
        candidates.extend(ref_by_kind["cands_by_ak"].get(target_ak, ()))
    return candidates


def _filter_state_candidates(candidates: list[dict[str, Any]], *, is_dental_only: bool) -> list[dict[str, Any]]:
    if not is_dental_only:
        return candidates
    return [cand for cand in candidates if is_dental_nppes_candidate(cand)]


def _match_state_tiers(
    office_by_field: dict[str, Any],
    clinician_by_field: dict[str, Any],
    name: ClinicianName,
    sex_filter: str,
    ref_by_kind: dict[str, Any],
) -> tuple[str | None, str, dict[str, Any] | None]:
    state = str(office_by_field.get("State") or "").strip().upper()
    is_dental_only = bool(clinician_by_field.get("IsDentalOnly"))
    state_pool = _filter_state_candidates(
        list(ref_by_kind["cands_by_state_last"].get((state, name.surname), ())),
        is_dental_only=is_dental_only,
    )
    exact_cands = [cand for cand in state_pool if classify_clinician_name(name, cand, context="exact")]
    cand_by_npi = {cand["npi"]: cand for cand in exact_cands}

    phones = _clinician_phones(office_by_field, clinician_by_field)
    if phones:
        phone_set = set(phones)
        npi, is_ambig = select_unique_with_sex_tiebreak(
            exact_cands, lambda cand: bool(phone_set & set(cand.get("phones") or ())), sex_filter
        )
        if npi is not None:
            return npi, "tier_2a_phone", cand_by_npi[npi]
        if is_ambig:
            return None, "ambiguous", None

    zip5 = str(office_by_field.get("Zip") or "").strip()[:5]
    if zip5:
        npi, is_ambig = select_unique_with_sex_tiebreak(
            exact_cands, lambda cand: zip5 in (cand.get("zips") or ()), sex_filter
        )
        if npi is not None:
            return npi, "tier_2b_zip5", cand_by_npi[npi]
        if is_ambig:
            return None, "ambiguous", None

    npi, is_ambig = select_unique_with_sex_tiebreak(exact_cands, lambda _cand: True, sex_filter)
    if npi is not None:
        return npi, "tier_3_state_unique", cand_by_npi[npi]
    if is_ambig:
        return None, "ambiguous", None

    return _match_compound_zip_tier(state, zip5, name, sex_filter, is_dental_only, ref_by_kind)


def _match_compound_zip_tier(
    state: str,
    zip5: str,
    name: ClinicianName,
    sex_filter: str,
    is_dental_only: bool,
    ref_by_kind: dict[str, Any],
) -> tuple[str | None, str, dict[str, Any] | None]:
    if not zip5:
        return None, "unmatched", None
    toks = compound_lookup_tokens(name.surname_tokens, name.given_tokens)
    if not toks:
        return None, "unmatched", None
    tok_by_npi = {
        cand["npi"]: cand
        for tok in toks
        for cand in _filter_state_candidates(
            list(ref_by_kind["cands_by_state_tok"].get((state, tok), ())),
            is_dental_only=is_dental_only,
        )
        if zip5 in (cand.get("zips") or ()) and classify_clinician_name(name, cand, context="zip")
    }
    npi, is_ambig = select_unique_with_sex_tiebreak(list(tok_by_npi.values()), lambda _cand: True, sex_filter)
    if npi is not None:
        return npi, "tier_2b_compound_zip5", tok_by_npi[npi]
    if is_ambig:
        return None, "ambiguous", None
    return None, "unmatched", None


def _match_clinician_entry(
    office_id: str,
    office_by_field: dict[str, Any],
    clinician_by_field: dict[str, Any],
    name: ClinicianName,
    keys_by_office: dict[str, tuple[str | None, str | None]],
    ref_by_kind: dict[str, Any],
) -> tuple[str | None, str, dict[str, Any] | None]:
    decision_key = _office_decision_key(office_id, clinician_by_field)
    if decision := ref_by_kind["office_decisions"].get(decision_key):
        return decision
    sex = str(clinician_by_field.get("ProviderSex") or "").strip().upper()
    sex_filter = sex if sex in {"M", "F"} else ""
    is_dental_only = bool(clinician_by_field.get("IsDentalOnly"))

    ak_cands = _ak_candidates(office_id, keys_by_office, ref_by_kind)
    npi, tier, cand = _match_office_pool(name, sex_filter, ak_cands, is_dental_only=is_dental_only, prefix="tier_1a")
    if npi is not None or tier == "office_ambiguous":
        return npi, tier, cand

    _, prem_key = keys_by_office[office_id]
    pk_cands = list(ref_by_kind["cands_by_pk"].get(prem_key, ())) if prem_key else []
    npi, tier, cand = _match_office_pool(name, sex_filter, pk_cands, is_dental_only=is_dental_only, prefix="tier_1b")
    if npi is not None or tier == "office_ambiguous":
        return npi, tier, cand

    return _match_state_tiers(office_by_field, clinician_by_field, name, sex_filter, ref_by_kind)


def _has_compatible_given_names(left_given: list[str], right_given: list[str]) -> bool:
    if not left_given or not right_given:
        return False
    left_first, right_first = left_given[0], right_given[0]
    if left_first == right_first or is_edit_distance_le_one(left_first, right_first):
        left_mids, right_mids = left_given[1:], right_given[1:]
    elif min(len(left_first), len(right_first)) == 1 and left_first[0] == right_first[0]:
        left_mids, right_mids = left_given[1:], right_given[1:]
    elif len(left_given) >= 2 and "".join(left_given[:2]) == right_first:
        left_mids, right_mids = left_given[2:], right_given[1:]
    elif len(right_given) >= 2 and "".join(right_given[:2]) == left_first:
        left_mids, right_mids = left_given[1:], right_given[2:]
    else:
        return False
    for left_mid, right_mid in zip(left_mids, right_mids, strict=False):
        if left_mid[0] != right_mid[0]:
            return False
        if len(left_mid) > 1 and len(right_mid) > 1 and left_mid != right_mid:
            return False
    return True


def is_clinician_identity_compatible(
    left_name: ClinicianName,
    left_sex: str,
    right_name: ClinicianName,
    right_sex: str,
) -> bool:
    """Return True when surname, given, middle, and sex evidence agree on one clinician."""
    norm_left_sex = left_sex.strip().upper()
    norm_right_sex = right_sex.strip().upper()
    if norm_left_sex in {"M", "F"} and norm_right_sex in {"M", "F"} and norm_left_sex != norm_right_sex:
        return False
    if not is_surname_group_compatible([left_name, right_name]):
        return False
    return _has_compatible_given_names(left_name.given_tokens, right_name.given_tokens)


def _collect_sys_provider_id_groups(
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...],
    parsed_by_pair: dict[tuple[str, str], ClinicianName],
    provisional_by_pair: dict[tuple[str, str], tuple[str | None, str, dict[str, Any] | None]],
) -> tuple[
    dict[tuple[str, str], list[tuple[tuple[str, str], ClinicianName, str]]],
    dict[tuple[str, str], list[ClinicianName]],
    dict[tuple[str, str], set[str]],
    dict[tuple[str, str], list[tuple[ClinicianName, str]]],
]:
    pending_by_key: dict[tuple[str, str], list[tuple[tuple[str, str], ClinicianName, str]]] = defaultdict(list)
    names_by_key: dict[tuple[str, str], list[ClinicianName]] = defaultdict(list)
    all_npis_by_key: dict[tuple[str, str], set[str]] = defaultdict(set)
    direct_anchors_by_key: dict[tuple[str, str], list[tuple[ClinicianName, str]]] = defaultdict(list)
    for office_id, provider_key, state, clinician_by_field in clinician_entries:
        sys_pid = str(clinician_by_field.get("SysProviderId") or "").strip()
        if not sys_pid or not state:
            continue
        pair = (office_id, provider_key)
        anchor_key = (state, sys_pid)
        parsed_name = parsed_by_pair[pair]
        sex = str(clinician_by_field.get("ProviderSex") or "").strip().upper()
        names_by_key[anchor_key].append(parsed_name)
        npi, tier, _cand = provisional_by_pair[pair]
        if tier == "unmatched":
            pending_by_key[anchor_key].append((pair, parsed_name, sex))
        elif npi:
            all_npis_by_key[anchor_key].add(npi)
            if tier in _DIRECT_OFFICE_TIERS:
                direct_anchors_by_key[anchor_key].append((parsed_name, sex))
    return pending_by_key, names_by_key, all_npis_by_key, direct_anchors_by_key


def _propagate_sys_provider_id_anchors(
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...],
    parsed_by_pair: dict[tuple[str, str], ClinicianName],
    provisional_by_pair: dict[tuple[str, str], tuple[str | None, str, dict[str, Any] | None]],
) -> None:
    """Propagate a unique direct Tier-1 NPI across compatible clinics sharing (state, SysProviderId)."""
    pending_by_key, names_by_key, all_npis_by_key, direct_anchors_by_key = _collect_sys_provider_id_groups(
        clinician_entries, parsed_by_pair, provisional_by_pair
    )
    for anchor_key, pending_members in pending_by_key.items():
        all_npis = all_npis_by_key.get(anchor_key)
        direct_anchors = direct_anchors_by_key.get(anchor_key)
        if not all_npis or len(all_npis) != 1 or not direct_anchors:
            continue
        if not is_surname_group_compatible(names_by_key[anchor_key]):
            continue
        chosen_npi = next(iter(all_npis))
        for pair, pending_name, pending_sex in pending_members:
            if all(
                is_clinician_identity_compatible(anchor_name, anchor_sex, pending_name, pending_sex)
                for anchor_name, anchor_sex in direct_anchors
            ):
                provisional_by_pair[pair] = (chosen_npi, "tier_4_provider_id", None)


def _has_compatible_anchor_middles(sibling_evidence: set[tuple[str, tuple[str, ...], bool]]) -> bool:
    middles = (middle for _, middle, _ in sibling_evidence if middle)
    for position in zip_longest(*middles, fillvalue=""):
        tokens = {token for token in position if token}
        if len({token[0] for token in tokens}) > 1 or sum(len(token) > 1 for token in tokens) > 1:
            return False
    return True


def _propagate_sibling_offices(
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...],
    parsed_by_pair: dict[tuple[str, str], ClinicianName],
    provisional_by_pair: dict[tuple[str, str], tuple[str | None, str, dict[str, Any] | None]],
) -> None:
    pending: dict[tuple[str, str, str], dict[tuple[str, str], tuple[str, ...]]] = defaultdict(dict)
    for office_id, provider_key, state, _clinician in clinician_entries:
        pair = (office_id, provider_key)
        last, _, given = parsed_by_pair[pair]
        if provisional_by_pair[pair][1] == "unmatched" and state and last and len(given) > 1 and len(given[1]) > 1:
            pending[state, last, given[0]][pair] = tuple(given[1:])
    if not pending:
        return
    anchors: dict[tuple[str, str, str], set[tuple[str, tuple[str, ...], bool]]] = defaultdict(set)
    for office_id, provider_key, state, _clinician in clinician_entries:
        pair = (office_id, provider_key)
        npi, tier, cand = provisional_by_pair[pair]
        last, _, given = parsed_by_pair[pair]
        if not npi or not given:
            continue
        sibling_key = (state, last, given[0])
        if sibling_key in pending:
            is_corroborated = tier in _DIRECT_OFFICE_TIERS and (
                cand is None or is_sibling_middle_compatible(given, cand)
            )
            anchors[sibling_key].add((npi, tuple(given[1:]), is_corroborated))
    for sibling_key, sibling_evidence in anchors.items():
        npis = {npi for npi, _, _ in sibling_evidence}
        if len(npis) != 1:
            continue
        middles = {middle for _, middle, trusted in sibling_evidence if trusted and middle}
        if not middles or not _has_compatible_anchor_middles(sibling_evidence):
            continue
        chosen_npi = next(iter(npis))
        for pair, middle in pending[sibling_key].items():
            if middle in middles:
                provisional_by_pair[pair] = (chosen_npi, "tier_4_sibling_office", None)


def resolve_clinicians_from_reference_index(
    offices_by_id: dict[str, dict[str, Any]],
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...],
    keys_by_office: dict[str, tuple[str | None, str | None]],
    reference_index: dict[str, Any],
) -> list[tuple[str, str, str | None, str]]:
    """Apply deterministic tiered medical+dental NPI resolution without ambiguous guesses."""
    parsed_by_pair: dict[tuple[str, str], ClinicianName] = {}
    provisional_by_pair: dict[tuple[str, str], tuple[str | None, str, dict[str, Any] | None]] = {}
    for office_id, provider_key, _state, clinician_by_field in clinician_entries:
        pair = (office_id, provider_key)
        name = prepare_phpkc_clinician_name(clinician_by_field)
        parsed_by_pair[pair] = name
        provisional_by_pair[pair] = _match_clinician_entry(
            office_id, offices_by_id[office_id], clinician_by_field, name, keys_by_office, reference_index
        )

    _propagate_sys_provider_id_anchors(clinician_entries, parsed_by_pair, provisional_by_pair)
    _propagate_sibling_offices(clinician_entries, parsed_by_pair, provisional_by_pair)

    surname_records_by_npi: dict[str, list[ClinicianName]] = defaultdict(list)
    for pair, (chosen_npi, _tier, _cand) in provisional_by_pair.items():
        if chosen_npi:
            surname_records_by_npi[chosen_npi].append(parsed_by_pair[pair])
    incompatible_npis = {npi for npi, names in surname_records_by_npi.items() if not is_surname_group_compatible(names)}

    final_resolutions: list[tuple[str, str, str | None, str]] = []
    for office_id, provider_key, _state, _clinician in clinician_entries:
        pair = (office_id, provider_key)
        chosen_npi, tier, _cand = provisional_by_pair[pair]
        if tier == "office_ambiguous":
            final_resolutions.append((office_id, provider_key, None, "ambiguous"))
        elif chosen_npi and chosen_npi in incompatible_npis:
            final_resolutions.append((office_id, provider_key, None, "ambiguous_cross_surname"))
        else:
            final_resolutions.append((office_id, provider_key, chosen_npi, tier))
    return final_resolutions


def empty_reference_index() -> dict[str, Any]:
    """Construct an empty reference index when database tables are absent in unit tests."""
    return {
        "office_decisions": {},
        "alias_by_ak": {},
        "cands_by_ak": defaultdict(list),
        "cands_by_pk": defaultdict(list),
        "cands_by_state_last": defaultdict(list),
        "cands_by_state_tok": defaultdict(list),
    }


def _normalize_npi_candidate(raw_rec: Any) -> dict[str, Any]:
    cand_by_field = dict(raw_rec)
    cand_by_field["is_dental"] = is_dental_nppes_candidate(cand_by_field)
    return cand_by_field


async def _load_active_type1_by_npis(
    driver: Any,
    schema: str,
    npi_ints: list[int],
    cache_by_npi: dict[str, dict[str, Any]],
    cancel_check: Any,
) -> None:
    missing = sorted({npi_num for npi_num in npi_ints if str(npi_num) not in cache_by_npi})
    if not missing:
        return
    npi_rel = storage_relation(schema, "npi")
    sql = f"SELECT {_NPI_PERSON_COLUMNS} FROM {npi_rel} n WHERE n.npi = ANY($1::bigint[]) AND {_ACTIVE_TYPE1_SQL}"
    for batch in batched(missing, _NPI_BATCH_SIZE):
        await cancel_check()
        for rec in await driver.fetch(sql, list(batch)):
            cache_by_npi[rec["npi"]] = _normalize_npi_candidate(rec)


async def _fetch_unified_keys(
    driver: Any,
    schema: str,
    column: str,
    key_values: list[str],
    cache_by_npi: dict[str, dict[str, Any]],
    target_map: dict[str, list[dict[str, Any]]],
    cancel_check: Any,
) -> None:
    if not key_values:
        return
    unified_rel = storage_relation(schema, "entity_address_unified")
    col_ident = storage_identifier(column)
    seen_pairs: set[tuple[str, str]] = set()
    sql = (
        f"SELECT DISTINCT u.{col_ident}::text AS k, u.npi::text AS npi "
        f"FROM {unified_rel} u WHERE u.{col_ident} = ANY($1::uuid[]) AND u.npi IS NOT NULL"
    )
    for batch in batched(key_values, _ADDRESS_BATCH_SIZE):
        await cancel_check()
        fetched = await driver.fetch(sql, list(batch))
        batch_npis = [int(rec["npi"]) for rec in fetched if rec["k"] and rec["npi"]]
        await _load_active_type1_by_npis(driver, schema, batch_npis, cache_by_npi, cancel_check)
        for rec in fetched:
            key_val, npi_val = rec["k"], rec["npi"]
            if not key_val or (key_val, npi_val) in seen_pairs:
                continue
            if (cand := cache_by_npi.get(npi_val)) is not None:
                seen_pairs.add((key_val, npi_val))
                target_map[key_val].append(cand)


def _has_recorded_office_decision(
    office_id: str,
    clinician_by_field: dict[str, Any],
    name: ClinicianName,
    cands: list[dict[str, Any]],
    prefix: str,
    index_by_kind: dict[str, Any],
) -> bool:
    sex = str(clinician_by_field.get("ProviderSex") or "").strip().upper()
    sex_filter = sex if sex in {"M", "F"} else ""
    decision = _match_office_pool(
        name,
        sex_filter,
        cands,
        is_dental_only=bool(clinician_by_field.get("IsDentalOnly")),
        prefix=prefix,
    )
    if decision[1] == "unmatched":
        return False
    index_by_kind["office_decisions"][_office_decision_key(office_id, clinician_by_field)] = decision
    return True


async def _query_address_candidates(
    driver: Any,
    schema_opts: tuple[str, bool],
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...],
    keys_by_office: dict[str, tuple[str | None, str | None]],
    cache_by_npi: dict[str, dict[str, Any]],
    index_by_kind: dict[str, Any],
    cancel_check: Any,
) -> None:
    schema, has_alias = schema_opts
    needed_aks = sorted({ak for oid, _pk, _st, _cl in clinician_entries if (ak := keys_by_office[oid][0])})
    if has_alias and needed_aks:
        alias_rel = storage_relation(schema, "address_alias_v1")
        for batch in batched(needed_aks, _ADDRESS_BATCH_SIZE):
            await cancel_check()
            for rec in await driver.fetch(
                f"SELECT source_address_key::text AS src, target_address_key::text AS tgt "
                f"FROM {alias_rel} WHERE source_address_key = ANY($1::uuid[])",
                list(batch),
            ):
                index_by_kind["alias_by_ak"][rec["src"]] = rec["tgt"]
    expanded_aks = sorted(set(needed_aks) | set(index_by_kind["alias_by_ak"].values()))
    await _fetch_unified_keys(
        driver, schema, "address_key", expanded_aks, cache_by_npi, index_by_kind["cands_by_ak"], cancel_check
    )
    needed_pks: set[str] = set()
    for office_id, _pk, _st, clinician_by_field in clinician_entries:
        name = prepare_phpkc_clinician_name(clinician_by_field)
        ak_cands = _ak_candidates(office_id, keys_by_office, index_by_kind)
        if not _has_recorded_office_decision(office_id, clinician_by_field, name, ak_cands, "tier_1a", index_by_kind):
            if pk := keys_by_office[office_id][1]:
                needed_pks.add(pk)
    await _fetch_unified_keys(
        driver, schema, "premise_key", sorted(needed_pks), cache_by_npi, index_by_kind["cands_by_pk"], cancel_check
    )


def _surnames_and_tokens_needed(
    offices_by_id: dict[str, dict[str, Any]],
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...],
    keys_by_office: dict[str, tuple[str | None, str | None]],
    index_by_kind: dict[str, Any],
) -> tuple[dict[str, set[str]], dict[str, set[str]], dict[str, set[str]]]:
    surnames_by_state: dict[str, set[str]] = defaultdict(set)
    tokens_by_state: dict[str, set[str]] = defaultdict(set)
    zips_by_state: dict[str, set[str]] = defaultdict(set)
    for office_id, _pk, state, clinician_by_field in clinician_entries:
        name = prepare_phpkc_clinician_name(clinician_by_field)
        if not state or not name.surname:
            continue
        decision_key = _office_decision_key(office_id, clinician_by_field)
        if decision_key in index_by_kind["office_decisions"]:
            continue
        _, prem_key = keys_by_office[office_id]
        pk_cands = list(index_by_kind["cands_by_pk"].get(prem_key, ())) if prem_key else []
        if _has_recorded_office_decision(office_id, clinician_by_field, name, pk_cands, "tier_1b", index_by_kind):
            continue
        surnames_by_state[state].add(name.surname)
        zip5 = str(offices_by_id[office_id].get("Zip") or "").strip()[:5]
        if zip5 and (toks := compound_lookup_tokens(name.surname_tokens, name.given_tokens)):
            tokens_by_state[state].update(toks)
            zips_by_state[state].add(zip5)
    return surnames_by_state, tokens_by_state, zips_by_state


def _index_candidate_terms(
    cand_by_field: dict[str, Any],
    wanted_surnames: set[str],
    wanted_tokens: set[str],
) -> tuple[list[str], list[str]]:
    surnames = sorted(
        {
            surname
            for lk in ("provider_last_name", "provider_other_last_name")
            if (surname := "".join(clean_surname_tokens(cand_by_field.get(lk)))) in wanted_surnames
        }
    )
    cand_toks: set[str] = set()
    if wanted_tokens:
        for lk, mk in (
            ("provider_last_name", "provider_middle_name"),
            ("provider_other_last_name", "provider_other_middle_name"),
        ):
            cand_toks.update(meaningful_surname_tokens(clean_surname_tokens(cand_by_field.get(lk))))
            cand_toks.update(tok for tok in clean_name_tokens(cand_by_field.get(mk)) if len(tok) >= 3)
        cand_toks &= wanted_tokens
    return surnames, sorted(cand_toks)


def _index_state_candidate(
    raw_rec: Any,
    state: str,
    wanted_surnames: set[str],
    wanted_tokens: set[str],
    index_by_kind: dict[str, Any],
    seen_keys: tuple[set[tuple[str, str, str]], set[tuple[str, str, str]]],
) -> None:
    seen_last_keys, seen_tok_keys = seen_keys
    cand_by_field = _normalize_npi_candidate(raw_rec)
    surnames, cand_toks = _index_candidate_terms(cand_by_field, wanted_surnames, wanted_tokens)
    npi = cand_by_field["npi"]
    for surname in surnames:
        key = (state, surname, npi)
        if key not in seen_last_keys:
            seen_last_keys.add(key)
            index_by_kind["cands_by_state_last"][state, surname].append(cand_by_field)
    for tok in cand_toks:
        key = (state, tok, npi)
        if key not in seen_tok_keys:
            seen_tok_keys.add(key)
            index_by_kind["cands_by_state_tok"][state, tok].append(cand_by_field)


def _state_candidate_queries(schema: str) -> tuple[str, str]:
    npi_rel = storage_relation(schema, "npi")
    unified_rel = storage_relation(schema, "entity_address_unified")
    select_cols = (
        f"{_NPI_PERSON_COLUMNS}, u.state_code AS st, "
        f"array_agg(DISTINCT u.zip5) FILTER (WHERE u.zip5 IS NOT NULL) AS zips, "
        f"array_agg(DISTINCT right(regexp_replace(coalesce(u.phone_number, ''), '\\D', '', 'g'), 10)) "
        f"FILTER (WHERE length(regexp_replace(coalesce(u.phone_number, ''), '\\D', '', 'g')) >= 10) AS phones"
    )
    group_by = f"GROUP BY {_NPI_GROUP_BY_COLUMNS}, u.state_code"
    surname_sql = (
        f"SELECT {select_cols} FROM {unified_rel} u JOIN {npi_rel} n ON n.npi = u.npi "
        f"WHERE u.state_code = $1 AND u.npi IS NOT NULL AND {_ACTIVE_TYPE1_SQL} "
        f"AND (regexp_replace(upper(coalesce(n.provider_last_name, '')), '[^[:alnum:]]', '', 'g') = ANY($2::text[]) "
        f"OR regexp_replace(upper(coalesce(n.provider_other_last_name, '')), '[^[:alnum:]]', '', 'g') = ANY($2::text[])) "
        f"{group_by}"
    )
    zip_sql = (
        f"SELECT {select_cols} FROM {unified_rel} u JOIN {npi_rel} n ON n.npi = u.npi "
        f"WHERE u.zip5 = ANY($1::varchar[]) AND u.state_code = $2 AND u.npi IS NOT NULL AND {_ACTIVE_TYPE1_SQL} "
        f"AND (regexp_split_to_array(upper(coalesce(n.provider_last_name, '')), '[^[:alnum:]]+') && $3::text[] "
        f"OR regexp_split_to_array(upper(coalesce(n.provider_other_last_name, '')), '[^[:alnum:]]+') && $3::text[] "
        f"OR regexp_split_to_array(upper(coalesce(n.provider_middle_name, '')), '[^[:alnum:]]+') && $3::text[] "
        f"OR regexp_split_to_array(upper(coalesce(n.provider_other_middle_name, '')), '[^[:alnum:]]+') && $3::text[]) "
        f"{group_by}"
    )
    return surname_sql, zip_sql


async def _query_state_candidates(
    driver: Any,
    schema: str,
    offices_by_id: dict[str, dict[str, Any]],
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...],
    keys_by_office: dict[str, tuple[str | None, str | None]],
    index_by_kind: dict[str, Any],
    cancel_check: Any,
) -> None:
    surnames_by_state, tokens_by_state, zips_by_state = _surnames_and_tokens_needed(
        offices_by_id, clinician_entries, keys_by_office, index_by_kind
    )
    if not surnames_by_state and not zips_by_state:
        return
    surname_sql, zip_sql = _state_candidate_queries(schema)
    seen_keys: tuple[set[tuple[str, str, str]], set[tuple[str, str, str]]] = (set(), set())
    for state in sorted(surnames_by_state):
        wanted_surnames = surnames_by_state[state]
        wanted_tokens = tokens_by_state.get(state, set())
        for batch in batched(sorted(wanted_surnames), _SURNAME_BATCH_SIZE):
            await cancel_check()
            for rec in await driver.fetch(surname_sql, state, list(batch)):
                _index_state_candidate(rec, state, wanted_surnames, wanted_tokens, index_by_kind, seen_keys)
    for state in sorted(zips_by_state):
        wanted_tokens = tokens_by_state.get(state, set())
        if not wanted_tokens:
            continue
        token_list = sorted(wanted_tokens)
        for zip_batch in batched(sorted(zips_by_state[state]), _ZIP_BATCH_SIZE):
            await cancel_check()
            for rec in await driver.fetch(zip_sql, list(zip_batch), state, token_list):
                _index_state_candidate(rec, state, set(), wanted_tokens, index_by_kind, seen_keys)


async def load_reference_index_from_db(
    directory: Any,
    offices_by_id: dict[str, dict[str, Any]],
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...],
    keys_by_office: dict[str, tuple[str | None, str | None]],
    cancel_check: Any,
) -> dict[str, Any]:
    """Query entity_address_unified, address_alias_v1, and npi in bounded read-only batches."""
    index_by_kind = empty_reference_index()
    if not clinician_entries or (_FACTORY.get() is None and _PUBLISHER.get() is None):
        return index_by_kind
    schema = directory._schema()
    storage_identifier(schema)
    async with source_readonly_transaction(directory.db, isolation="read committed") as session:
        driver = await _copy_driver(session)
        has_tables = await driver.fetchval(
            "SELECT to_regclass($1) IS NOT NULL AND to_regclass($2) IS NOT NULL",
            f"{schema}.entity_address_unified",
            f"{schema}.npi",
        )
        if not has_tables:
            return index_by_kind
        has_alias = await driver.fetchval("SELECT to_regclass($1) IS NOT NULL", f"{schema}.address_alias_v1")
        cache_by_npi: dict[str, dict[str, Any]] = {}
        await _query_address_candidates(
            driver, (schema, has_alias), clinician_entries, keys_by_office, cache_by_npi, index_by_kind, cancel_check
        )
        await _query_state_candidates(
            driver, schema, offices_by_id, clinician_entries, keys_by_office, index_by_kind, cancel_check
        )
    return index_by_kind
