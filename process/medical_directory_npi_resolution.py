# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Deterministic read-only Stage 2 medical clinician NPI resolution via indexed address and ZIP lookups."""

from __future__ import annotations

import re
from collections import defaultdict
from itertools import batched, zip_longest
from typing import Any

from db.plan_release_storage import storage_identifier, storage_relation
from process.clinician_name_matching import (
    classify_clinician_name,
    clean_name_tokens,
    clean_surname_tokens,
    compound_lookup_tokens,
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

_TOLL_FREE_PREFIXES = frozenset({"800", "888", "877", "866", "855", "844", "833"})
_ADDRESS_BATCH_SIZE = 2000
_ZIP_BATCH_SIZE = 500
_NPI_BATCH_SIZE = 2000
_SURNAME_BATCH_SIZE = 200
_CREDENTIAL_SUFFIX_RE = re.compile(
    r"(?:,?\s*\b(?:M\.?D\.?|D\.?O\.?|N\.?P\.?|P\.?A\.?(?:-?C)?|D\.?P\.?M\.?|D\.?C\.?|O\.?D\.?|"
    r"D\.?D\.?S\.?|D\.?M\.?D\.?|P\.?H\.?D\.?|P\.?S\.?Y\.?D\.?|L\.?C\.?S\.?W\.?|L\.?P\.?C\.?|"
    r"L\.?M\.?F\.?T\.?|L\.?M\.?H\.?C\.?|C\.?R\.?N\.?A\.?|C\.?N\.?M\.?|A\.?P\.?R\.?N\.?|"
    r"F\.?N\.?P\.?|A\.?N\.?P\.?|P\.?T\.?|D\.?P\.?T\.?|O\.?T\.?|A\.?U\.?D\.?|B\.?C\.?B\.?A\.?)\b\.?)+$",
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
    "n.provider_sex_code"
)
_DIRECT_OFFICE_TIERS = frozenset(
    {
        "tier_1a_address_key",
        "tier_1b_premise_key",
        "tier_1a_compound_last",
        "tier_1b_compound_last",
    }
)
_PROVIDER_ID_ANCHOR_TIERS = _DIRECT_OFFICE_TIERS | frozenset(
    {
        "tier_2a_phone",
        "tier_2b_zip5",
        "tier_2b_compound_zip5",
        "tier_3_state_unique",
    }
)


def _trimmed_field(mapping_by_field: dict[str, Any], field_name: str) -> str:
    raw_field = mapping_by_field.get(field_name)
    if not isinstance(raw_field, str):
        return ""
    return " ".join(raw_field.strip().split())


def _strip_medical_credentials(raw_part: str) -> str:
    return _CREDENTIAL_SUFFIX_RE.sub("", str(raw_part or "").strip()).strip(" ,")


def prepare_medical_clinician_name(clinician_by_field: dict[str, Any]):
    """Prepare normalized surname and given tokens from separate clinician name fields."""
    last_name = _strip_medical_credentials(_trimmed_field(clinician_by_field, "ProviderLastName"))
    first_name = _strip_medical_credentials(_trimmed_field(clinician_by_field, "ProviderFirstName"))
    return prepare_clinician_name(last_name, first_name)


def _office_address_tuple(office_by_field: dict[str, Any]) -> tuple[str, str, str, str, str]:
    return (
        _trimmed_field(office_by_field, "Address1"),
        _trimmed_field(office_by_field, "Address2"),
        _trimmed_field(office_by_field, "City"),
        _trimmed_field(office_by_field, "State").upper(),
        re.sub(r"\D", "", _trimmed_field(office_by_field, "Zip"))[:5],
    )


def compute_office_address_keys(offices_by_id: dict[str, dict[str, Any]]) -> dict[str, tuple[str | None, str | None]]:
    """Compute canonical address_key and premise_key UUID strings once per distinct office."""
    distinct_addrs = list(dict.fromkeys(_office_address_tuple(office) for office in offices_by_id.values()))
    if not distinct_addrs:
        return {}
    canonical_entries = address_fast.canonicalize_batch((*addr, "US") for addr in distinct_addrs)
    keys_by_addr = {
        addr: (canonical["address_key"], canonical["premise_key"])
        for addr, canonical in zip(distinct_addrs, canonical_entries, strict=True)
    }
    return {office_id: keys_by_addr[_office_address_tuple(office)] for office_id, office in offices_by_id.items()}


def _clean_phone10(raw_phone: str) -> str:
    digits = re.sub(r"\D", "", raw_phone or "")[-10:]
    if len(digits) != 10 or digits[:3] in _TOLL_FREE_PREFIXES:
        return ""
    return digits


def _candidate_by_npi(candidates: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    return {candidate["npi"]: candidate for candidate in candidates}


def _match_office_pool(name, sex: str, pool: list[dict[str, Any]], prefix: str):
    selection = select_office_clinician(name, pool, sex=sex)
    if selection.ambiguous:
        return None, "office_ambiguous", None
    if selection.candidate is None:
        return None, "unmatched", None
    suffix = ("address_key" if prefix == "tier_1a" else "premise_key") if selection.rule == "exact" else selection.rule
    return selection.candidate["npi"], f"{prefix}_{suffix}", selection.candidate


def _office_decision_key(office_id: str, clinician_by_field: dict[str, Any]) -> tuple[str, str, str, str]:
    return (
        office_id,
        _trimmed_field(clinician_by_field, "ProviderLastName"),
        _trimmed_field(clinician_by_field, "ProviderFirstName"),
        _trimmed_field(clinician_by_field, "ProviderSex").upper(),
    )


def _address_key_pool(
    office_id: str,
    keys_by_office: dict[str, tuple[str | None, str | None]],
    index_by_kind: dict[str, Any],
) -> list[dict[str, Any]]:
    addr_key, _ = keys_by_office[office_id]
    pool = list(index_by_kind["cands_by_ak"].get(addr_key, ())) if addr_key else []
    if addr_key and (target_ak := index_by_kind["alias_by_ak"].get(addr_key)):
        pool.extend(index_by_kind["cands_by_ak"].get(target_ak, ()))
    return pool


def _merge_exact_candidates(
    zip5: str,
    name,
    index_by_kind: dict[str, Any],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    zip_exact_by_npi: dict[str, dict[str, Any]] = {}
    all_exact_by_npi: dict[str, dict[str, Any]] = {}
    if zip5:
        for cand in index_by_kind["cands_by_zip_last"].get((zip5, name.surname), ()):
            if classify_clinician_name(name, cand, context="exact"):
                zip_exact_by_npi[cand["npi"]] = cand
                all_exact_by_npi[cand["npi"]] = cand
    for cand in index_by_kind.get("cands_by_name_last", {}).get(name.surname, ()):
        if not classify_clinician_name(name, cand, context="exact"):
            continue
        all_exact_by_npi.setdefault(cand["npi"], cand)
        if zip5 and zip5 in (cand.get("zips") or ()):
            zip_exact_by_npi.setdefault(cand["npi"], cand)
    return list(zip_exact_by_npi.values()), list(all_exact_by_npi.values())


def _match_compound_zip_tier(zip5: str, name, sex: str, index_by_kind: dict[str, Any]):
    if not zip5:
        return None, "unmatched", None
    toks = compound_lookup_tokens(name.surname_tokens, name.given_tokens)
    if not toks:
        return None, "unmatched", None
    zip_tok_index = index_by_kind.get("cands_by_zip_tok", {})
    tok_by_npi = _candidate_by_npi(
        [
            cand
            for tok in toks
            for cand in zip_tok_index.get((zip5, tok), ())
            if classify_clinician_name(name, cand, context="zip")
        ]
    )
    if not tok_by_npi:
        return None, "unmatched", None
    npi, is_ambig = select_unique_with_sex_tiebreak(list(tok_by_npi.values()), lambda _cand: True, sex)
    if npi is not None:
        return npi, "tier_2b_compound_zip5", tok_by_npi[npi]
    if is_ambig:
        return None, "ambiguous", None
    return None, "unmatched", None


def _has_exact_national_first_name(name, cand: dict[str, Any]) -> bool:
    if len(name.surname) < 3 or not name.given_tokens or len(name.given_tokens[0]) < 3:
        return False
    first_token = name.given_tokens[0]
    for first_col in ("provider_first_name", "provider_other_first_name"):
        cand_tokens = clean_name_tokens(cand.get(first_col))
        if cand_tokens and cand_tokens[0] == first_token:
            return True
    return False


def _match_phone_tier(
    phone10: str,
    sex: str,
    zip_exact_cands: list[dict[str, Any]],
    all_exact_cands: list[dict[str, Any]],
):
    if not phone10:
        return None, "unmatched", None
    for pool in (zip_exact_cands, all_exact_cands):
        if not pool:
            continue
        cand_by_npi = _candidate_by_npi(pool)
        npi, is_ambig = select_unique_with_sex_tiebreak(pool, lambda cand: phone10 in (cand.get("phones") or ()), sex)
        if npi is not None:
            return npi, "tier_2a_phone", cand_by_npi[npi]
        if is_ambig:
            return None, "ambiguous", None
    return None, "unmatched", None


def _match_state_and_national_tiers(
    state: str,
    name,
    sex: str,
    all_exact_cands: list[dict[str, Any]],
):
    if not all_exact_cands:
        return None, "unmatched", None
    if state:
        state_cands = [cand for cand in all_exact_cands if state in (cand.get("states") or ())]
        if state_cands:
            state_by_npi = _candidate_by_npi(state_cands)
            npi, is_ambig = select_unique_with_sex_tiebreak(state_cands, lambda _cand: True, sex)
            if npi is not None:
                return npi, "tier_3_state_unique", state_by_npi[npi]
            if is_ambig:
                return None, "ambiguous", None
            return None, "unmatched", None
    if len(all_exact_cands) == 1 and _has_exact_national_first_name(name, all_exact_cands[0]):
        chosen = all_exact_cands[0]
        cand_sex = (chosen.get("provider_sex_code") or "").strip().upper()
        if not sex or not cand_sex or cand_sex == sex:
            return chosen["npi"], "tier_3b_national_unique", chosen
    return None, "unmatched", None


def _match_zip_tiers(office_by_field: dict[str, Any], name, sex: str, index_by_kind: dict[str, Any]):
    zip5 = re.sub(r"\D", "", _trimmed_field(office_by_field, "Zip"))[:5]
    state = _trimmed_field(office_by_field, "State").upper()
    zip_exact_cands, all_exact_cands = _merge_exact_candidates(zip5, name, index_by_kind)
    phone10 = _clean_phone10(_trimmed_field(office_by_field, "ContactPhone"))
    npi, tier, cand = _match_phone_tier(phone10, sex, zip_exact_cands, all_exact_cands)
    if npi is not None or tier == "ambiguous":
        return npi, tier, cand
    if zip_exact_cands:
        cand_by_npi = _candidate_by_npi(zip_exact_cands)
        npi, is_ambig = select_unique_with_sex_tiebreak(zip_exact_cands, lambda _cand: True, sex)
        if npi is not None:
            return npi, "tier_2b_zip5", cand_by_npi[npi]
        if is_ambig:
            return None, "ambiguous", None
    npi, tier, cand = _match_compound_zip_tier(zip5, name, sex, index_by_kind)
    if npi is not None or tier == "ambiguous":
        return npi, tier, cand
    return _match_state_and_national_tiers(state, name, sex, all_exact_cands)


def _match_clinician_entry(
    office_id: str,
    office_by_field: dict[str, Any],
    clinician_by_field: dict[str, Any],
    name,
    keys_by_office: dict[str, tuple[str | None, str | None]],
    index_by_kind: dict[str, Any],
):
    decision_key = _office_decision_key(office_id, clinician_by_field)
    if decision := index_by_kind["office_decisions"].get(decision_key):
        return decision
    sex = _trimmed_field(clinician_by_field, "ProviderSex").upper()
    sex_filter = sex if sex in {"M", "F"} else ""
    ak_pool = _address_key_pool(office_id, keys_by_office, index_by_kind)
    npi, tier, cand = _match_office_pool(name, sex_filter, ak_pool, "tier_1a")
    if npi is not None or tier == "office_ambiguous":
        return npi, tier, cand
    _, prem_key = keys_by_office[office_id]
    pk_pool = list(index_by_kind["cands_by_pk"].get(prem_key, ())) if prem_key else []
    npi, tier, cand = _match_office_pool(name, sex_filter, pk_pool, "tier_1b")
    if npi is not None or tier == "office_ambiguous":
        return npi, tier, cand
    return _match_zip_tiers(office_by_field, name, sex_filter, index_by_kind)


def _propagate_provider_id_anchors(clinician_entries, parsed_by_pair, provisional_by_pair) -> None:
    pending_by_key = defaultdict(list)
    names_by_key = defaultdict(list)
    anchors_by_key = defaultdict(set)
    assigned_by_key = defaultdict(set)
    for office_id, provider_id, _state, _clinician in clinician_entries:
        pair = (office_id, provider_id)
        key = provider_id
        names_by_key[key].append(parsed_by_pair[pair])
        npi, tier, _cand = provisional_by_pair[pair]
        if tier == "unmatched":
            pending_by_key[key].append(pair)
        elif npi:
            assigned_by_key[key].add(npi)
            if tier in _PROVIDER_ID_ANCHOR_TIERS:
                anchors_by_key[key].add(npi)
    for key, pairs in pending_by_key.items():
        anchor_npis = anchors_by_key.get(key)
        assigned_npis = assigned_by_key.get(key)
        if (
            not anchor_npis
            or not assigned_npis
            or len(assigned_npis) != 1
            or not is_surname_group_compatible(names_by_key[key])
        ):
            continue
        chosen_npi = next(iter(anchor_npis))
        for pair in pairs:
            provisional_by_pair[pair] = (chosen_npi, "tier_4_provider_id", None)


def _has_compatible_anchor_middles(sibling_evidence: set[tuple[str, tuple[str, ...], bool]]) -> bool:
    middles: list[tuple[str, ...]] = [middle for _, middle, _ in sibling_evidence if middle]
    for position in zip_longest(*middles, fillvalue=""):
        tokens = {token for token in position if token}
        if len({token[0] for token in tokens}) > 1 or sum(len(token) > 1 for token in tokens) > 1:
            return False
    return True


def _propagate_sibling_offices(clinician_entries, parsed_by_pair, provisional_by_pair) -> None:
    pending_by_key = defaultdict(dict)
    for office_id, provider_id, state, _clinician in clinician_entries:
        pair = (office_id, provider_id)
        last, _, given = parsed_by_pair[pair]
        if provisional_by_pair[pair][1] == "unmatched" and state and last and len(given) > 1 and len(given[1]) > 1:
            pending_by_key[state, last, given[0]][pair] = tuple(given[1:])
    if not pending_by_key:
        return
    anchors_by_key = defaultdict(set)
    for office_id, provider_id, state, _clinician in clinician_entries:
        pair = (office_id, provider_id)
        npi, tier, cand = provisional_by_pair[pair]
        last, _, given = parsed_by_pair[pair]
        key = (state, last, given[0]) if given else None
        if npi and key in pending_by_key:
            is_corroborated = tier in _DIRECT_OFFICE_TIERS and (
                cand is None or is_sibling_middle_compatible(given, cand)
            )
            anchors_by_key[key].add((npi, tuple(given[1:]), is_corroborated))
    for key, sibling_evidence in anchors_by_key.items():
        npis = {npi for npi, _, _ in sibling_evidence}
        middles = {middle for _, middle, is_trusted in sibling_evidence if is_trusted and middle}
        if len(npis) != 1 or not middles or not _has_compatible_anchor_middles(sibling_evidence):
            continue
        chosen_npi = next(iter(npis))
        for pair, middle in pending_by_key[key].items():
            if middle in middles:
                provisional_by_pair[pair] = (chosen_npi, "tier_4_sibling_office", None)


def resolve_clinicians_from_reference_index(
    offices_by_id: dict[str, dict[str, Any]],
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...],
    keys_by_office: dict[str, tuple[str | None, str | None]],
    reference_index: dict[str, Any],
) -> list[tuple[str, str, str | None, str]]:
    """Apply deterministic tiered medical NPI resolution without guessing across ambiguous candidates."""
    parsed_by_pair = {}
    provisional_by_pair = {}
    for office_id, provider_id, _state, clinician_by_field in clinician_entries:
        pair = (office_id, provider_id)
        name = prepare_medical_clinician_name(clinician_by_field)
        parsed_by_pair[pair] = name
        provisional_by_pair[pair] = _match_clinician_entry(
            office_id, offices_by_id[office_id], clinician_by_field, name, keys_by_office, reference_index
        )
    _propagate_provider_id_anchors(clinician_entries, parsed_by_pair, provisional_by_pair)
    _propagate_sibling_offices(clinician_entries, parsed_by_pair, provisional_by_pair)

    names_by_npi = defaultdict(list)
    for pair, (chosen_npi, _tier, _cand) in provisional_by_pair.items():
        if chosen_npi:
            names_by_npi[chosen_npi].append(parsed_by_pair[pair])
    incompatible_npis = {npi for npi, names in names_by_npi.items() if not is_surname_group_compatible(names)}

    final_resolutions: list[tuple[str, str, str | None, str]] = []
    for office_id, provider_id, _state, _clinician in clinician_entries:
        pair = (office_id, provider_id)
        chosen_npi, tier, _cand = provisional_by_pair[pair]
        if tier == "office_ambiguous":
            final_resolutions.append((office_id, provider_id, None, "ambiguous"))
        elif chosen_npi and chosen_npi in incompatible_npis:
            final_resolutions.append((office_id, provider_id, None, "ambiguous_cross_surname"))
        else:
            final_resolutions.append((office_id, provider_id, chosen_npi, tier))
    return final_resolutions


def empty_reference_index() -> dict[str, Any]:
    """Construct an empty reference index when database tables are absent in unit tests."""
    return {
        "office_decisions": {},
        "alias_by_ak": {},
        "cands_by_ak": defaultdict(list),
        "cands_by_pk": defaultdict(list),
        "cands_by_zip_last": defaultdict(list),
        "cands_by_zip_tok": defaultdict(list),
        "cands_by_name_last": defaultdict(list),
    }


async def _fetch_active_type1_npis(
    driver,
    schema: str,
    npi_numbers: list[int],
    npi_cache_by_id: dict[str, dict[str, Any] | None],
    cancel_check,
) -> None:
    missing_npis = [npi_num for npi_num in npi_numbers if str(npi_num) not in npi_cache_by_id]
    if not missing_npis:
        return
    npi_rel = storage_relation(schema, "npi")
    for batch in batched(missing_npis, _NPI_BATCH_SIZE):
        await cancel_check()
        fetched = await driver.fetch(
            f"SELECT {_NPI_PERSON_COLUMNS} FROM {npi_rel} n WHERE n.npi = ANY($1::bigint[]) AND {_ACTIVE_TYPE1_SQL}",
            list(batch),
        )
        found_by_npi = {rec["npi"]: dict(rec) for rec in fetched}
        for npi_num in batch:
            npi_str = str(npi_num)
            npi_cache_by_id[npi_str] = found_by_npi.get(npi_str)


async def _fetch_unified_key_candidates(
    driver,
    schema: str,
    column: str,
    key_values: list[str],
    target_by_key: dict[str, list[dict[str, Any]]],
    npi_cache_by_id: dict[str, dict[str, Any] | None],
    cancel_check,
) -> None:
    if not key_values:
        return
    unified_rel = storage_relation(schema, "entity_address_unified")
    col_ident = storage_identifier(column)
    seen_pairs: set[tuple[str, str]] = set()
    sql = (
        f"SELECT DISTINCT u.{col_ident}::text AS k, u.npi::text AS npi "
        f"FROM {unified_rel} u "
        f"WHERE u.{col_ident} = ANY($1::uuid[]) AND u.npi IS NOT NULL"
    )
    for batch in batched(key_values, _ADDRESS_BATCH_SIZE):
        await cancel_check()
        fetched = await driver.fetch(sql, list(batch))
        batch_npis = sorted({int(rec["npi"]) for rec in fetched if rec["k"] and rec["npi"]})
        await _fetch_active_type1_npis(driver, schema, batch_npis, npi_cache_by_id, cancel_check)
        for rec in fetched:
            key_val, npi_val = rec["k"], rec["npi"]
            if not key_val or (key_val, npi_val) in seen_pairs:
                continue
            cand = npi_cache_by_id.get(npi_val)
            if cand is not None:
                seen_pairs.add((key_val, npi_val))
                target_by_key[key_val].append(cand)


def _has_recorded_office_decision(
    office_id: str, clinician_by_field: dict[str, Any], name, pool, prefix, index_by_kind
) -> bool:
    sex = _trimmed_field(clinician_by_field, "ProviderSex").upper()
    sex_filter = sex if sex in {"M", "F"} else ""
    decision = _match_office_pool(name, sex_filter, pool, prefix)
    if decision[1] == "unmatched":
        return False
    index_by_kind["office_decisions"][_office_decision_key(office_id, clinician_by_field)] = decision
    return True


async def _load_address_aliases(driver, schema: str, needed_aks: list[str], index_by_kind, cancel_check) -> None:
    alias_rel = storage_relation(schema, "address_alias_v1")
    for batch in batched(needed_aks, _ADDRESS_BATCH_SIZE):
        await cancel_check()
        for rec in await driver.fetch(
            f"SELECT source_address_key::text AS src, target_address_key::text AS tgt "
            f"FROM {alias_rel} WHERE source_address_key = ANY($1::uuid[])",
            list(batch),
        ):
            index_by_kind["alias_by_ak"][rec["src"]] = rec["tgt"]


def _filter_unmatched_after_ak(clinician_entries, keys_by_office, index_by_kind):
    needed_pks: set[str] = set()
    after_ak_entries: list[tuple[str, str, str, dict[str, Any]]] = []
    for entry in clinician_entries:
        office_id, _pid, _st, clinician_by_field = entry
        name = prepare_medical_clinician_name(clinician_by_field)
        ak_pool = _address_key_pool(office_id, keys_by_office, index_by_kind)
        if not _has_recorded_office_decision(office_id, clinician_by_field, name, ak_pool, "tier_1a", index_by_kind):
            after_ak_entries.append(entry)
            if pk := keys_by_office[office_id][1]:
                needed_pks.add(pk)
    return after_ak_entries, sorted(needed_pks)


def _filter_unmatched_after_pk(after_ak_entries, keys_by_office, index_by_kind):
    unmatched_entries: list[tuple[str, str, str, dict[str, Any]]] = []
    for entry in after_ak_entries:
        office_id, _pid, _st, clinician_by_field = entry
        name = prepare_medical_clinician_name(clinician_by_field)
        _, prem_key = keys_by_office[office_id]
        pk_pool = list(index_by_kind["cands_by_pk"].get(prem_key, ())) if prem_key else []
        if not _has_recorded_office_decision(office_id, clinician_by_field, name, pk_pool, "tier_1b", index_by_kind):
            unmatched_entries.append(entry)
    return unmatched_entries


async def _query_address_and_premise_candidates(
    driver,
    schema: str,
    has_alias: bool,
    clinician_entries,
    keys_by_office,
    index_by_kind,
    npi_cache_by_id,
    cancel_check,
) -> list[tuple[str, str, str, dict[str, Any]]]:
    needed_aks = sorted({ak for oid, _pid, _st, _clin in clinician_entries if (ak := keys_by_office[oid][0])})
    if has_alias and needed_aks:
        await _load_address_aliases(driver, schema, needed_aks, index_by_kind, cancel_check)
    expanded_aks = sorted(set(needed_aks) | set(index_by_kind["alias_by_ak"].values()))
    await _fetch_unified_key_candidates(
        driver, schema, "address_key", expanded_aks, index_by_kind["cands_by_ak"], npi_cache_by_id, cancel_check
    )
    after_ak_entries, needed_pks = _filter_unmatched_after_ak(clinician_entries, keys_by_office, index_by_kind)
    await _fetch_unified_key_candidates(
        driver, schema, "premise_key", needed_pks, index_by_kind["cands_by_pk"], npi_cache_by_id, cancel_check
    )
    return _filter_unmatched_after_pk(after_ak_entries, keys_by_office, index_by_kind)


def _surname_query_forms(unmatched_entries) -> tuple[dict[str, list[Any]], list[str]]:
    names_by_norm_last: dict[str, list[Any]] = defaultdict(list)
    query_terms: set[str] = set()
    for _office_id, _pid, _st, clinician_by_field in unmatched_entries:
        name = prepare_medical_clinician_name(clinician_by_field)
        if not name.surname:
            continue
        names_by_norm_last[name.surname].append(name)
        query_terms.add(name.surname.lower())
        spaced = " ".join(name.surname_tokens).lower()
        if spaced:
            query_terms.add(spaced)
        if len(name.surname_tokens) > 1:
            query_terms.add("-".join(name.surname_tokens).lower())
        raw_last = _strip_medical_credentials(_trimmed_field(clinician_by_field, "ProviderLastName")).lower()
        if raw_last:
            query_terms.add(raw_last)
    return names_by_norm_last, sorted(query_terms)


async def _enrich_candidates_with_unified_locations(
    driver,
    schema: str,
    survivors_by_npi: dict[str, dict[str, Any]],
    cancel_check,
) -> dict[str, dict[str, Any]]:
    if not survivors_by_npi:
        return {}
    unified_rel = storage_relation(schema, "entity_address_unified")
    loc_sql = (
        f"SELECT u.npi::text AS npi, "
        f"array_agg(DISTINCT upper(btrim(u.state_code))) FILTER (WHERE u.state_code IS NOT NULL) AS states, "
        f"array_agg(DISTINCT u.zip5) FILTER (WHERE u.zip5 IS NOT NULL) AS zips, "
        f"array_agg(DISTINCT right(regexp_replace(coalesce(u.phone_number, ''), '\\D', '', 'g'), 10)) "
        f"FILTER (WHERE length(regexp_replace(coalesce(u.phone_number, ''), '\\D', '', 'g')) >= 10) AS phones "
        f"FROM {unified_rel} u "
        f"WHERE u.npi = ANY($1::bigint[]) "
        f"GROUP BY u.npi"
    )
    enriched_by_npi: dict[str, dict[str, Any]] = {
        npi: {**cand, "states": (), "zips": (), "phones": ()} for npi, cand in survivors_by_npi.items()
    }
    npi_ints = sorted(int(npi) for npi in survivors_by_npi)
    for batch in batched(npi_ints, _NPI_BATCH_SIZE):
        await cancel_check()
        for rec in await driver.fetch(loc_sql, list(batch)):
            npi_val = rec["npi"]
            if npi_val in enriched_by_npi:
                enriched_by_npi[npi_val] = {
                    **survivors_by_npi[npi_val],
                    "states": tuple(rec["states"] or ()),
                    "zips": tuple(rec["zips"] or ()),
                    "phones": tuple(rec["phones"] or ()),
                }
    return enriched_by_npi


def _filter_unmatched_after_zip(
    offices_by_id: dict[str, dict[str, Any]],
    unmatched_entries,
    index_by_kind: dict[str, Any],
) -> list[tuple[str, str, str, dict[str, Any]]]:
    remaining_entries: list[tuple[str, str, str, dict[str, Any]]] = []
    for entry in unmatched_entries:
        office_id, _pid, _st, clinician_by_field = entry
        name = prepare_medical_clinician_name(clinician_by_field)
        sex = _trimmed_field(clinician_by_field, "ProviderSex").upper()
        sex_filter = sex if sex in {"M", "F"} else ""
        _npi, tier, _cand = _match_zip_tiers(offices_by_id[office_id], name, sex_filter, index_by_kind)
        if tier == "unmatched":
            remaining_entries.append(entry)
    return remaining_entries


async def _query_name_fallback_candidates(
    driver,
    schema: str,
    after_zip_entries,
    index_by_kind: dict[str, Any],
    npi_cache_by_id: dict[str, dict[str, Any] | None],
    cancel_check,
) -> None:
    names_by_norm_last, query_terms = _surname_query_forms(after_zip_entries)
    if not query_terms:
        return
    surname_sql = (
        f"SELECT {_NPI_PERSON_COLUMNS} FROM {storage_relation(schema, 'npi')} n "
        f"WHERE {_ACTIVE_TYPE1_SQL} AND lower(coalesce(n.provider_last_name, '')) = ANY($1::text[])"
    )
    survivors_by_npi: dict[str, dict[str, Any]] = {}
    surnames_by_npi: dict[str, set[str]] = defaultdict(set)
    for term_batch in batched(query_terms, _SURNAME_BATCH_SIZE):
        await cancel_check()
        for rec in await driver.fetch(surname_sql, list(term_batch)):
            cand_by_field = dict(rec)
            npi_val = cand_by_field["npi"]
            npi_cache_by_id.setdefault(npi_val, cand_by_field)
            norm_last = prepare_clinician_name(cand_by_field.get("provider_last_name") or "", "").surname
            query_names = names_by_norm_last.get(norm_last)
            if query_names and any(
                classify_clinician_name(qname, cand_by_field, context="exact") for qname in query_names
            ):
                survivors_by_npi[npi_val] = cand_by_field
                surnames_by_npi[npi_val].add(norm_last)
    enriched_by_npi = await _enrich_candidates_with_unified_locations(driver, schema, survivors_by_npi, cancel_check)
    for npi_val, enriched_by_field in enriched_by_npi.items():
        for norm_last in surnames_by_npi[npi_val]:
            index_by_kind["cands_by_name_last"][norm_last].append(enriched_by_field)


def _index_zip_batch_candidates(
    fetched,
    surnames_by_zip,
    tokens_by_zip,
    npi_cache_by_id,
    index_by_kind,
) -> None:
    seen_zip_keys: set[tuple[str, str, str]] = {
        (zip5, surname, cand["npi"])
        for (zip5, surname), cands in index_by_kind["cands_by_zip_last"].items()
        for cand in cands
    }
    for rec in fetched:
        zip5 = rec["zip5"]
        cand = npi_cache_by_id.get(rec["npi"])
        if not zip5 or cand is None:
            continue
        wanted_surnames = surnames_by_zip[zip5]
        wanted_tokens = tokens_by_zip.get(zip5, set())
        enriched_by_field = {**cand, "phones": tuple(rec["phones"] or ())}
        for surname_field in ("provider_last_name", "provider_other_last_name"):
            raw_last = cand.get(surname_field)
            if not raw_last:
                continue
            norm_last = prepare_clinician_name(raw_last, "").surname
            key = (zip5, norm_last, cand["npi"])
            if norm_last in wanted_surnames and key not in seen_zip_keys:
                seen_zip_keys.add(key)
                index_by_kind["cands_by_zip_last"][(zip5, norm_last)].append(enriched_by_field)
        if wanted_tokens:
            cand_toks: set[str] = set()
            for last_col, mid_col in (
                ("provider_last_name", "provider_middle_name"),
                ("provider_other_last_name", "provider_other_middle_name"),
            ):
                cand_toks.update(meaningful_surname_tokens(clean_surname_tokens(cand.get(last_col))))
                cand_toks.update(tok for tok in clean_name_tokens(cand.get(mid_col)) if len(tok) >= 3)
            for tok in cand_toks & wanted_tokens:
                index_by_kind["cands_by_zip_tok"][(zip5, tok)].append(enriched_by_field)


async def _query_zip_candidates(
    driver,
    schema: str,
    offices_by_id: dict[str, dict[str, Any]],
    unmatched_entries,
    index_by_kind: dict[str, Any],
    npi_cache_by_id: dict[str, dict[str, Any] | None],
    cancel_check,
) -> None:
    surnames_by_zip: dict[str, set[str]] = defaultdict(set)
    tokens_by_zip: dict[str, set[str]] = defaultdict(set)
    for office_id, _pid, _st, clinician_by_field in unmatched_entries:
        zip5 = re.sub(r"\D", "", _trimmed_field(offices_by_id[office_id], "Zip"))[:5]
        name = prepare_medical_clinician_name(clinician_by_field)
        if zip5 and name.surname:
            surnames_by_zip[zip5].add(name.surname)
            tokens_by_zip[zip5].update(compound_lookup_tokens(name.surname_tokens, name.given_tokens))
    if not surnames_by_zip:
        return
    unified_rel = storage_relation(schema, "entity_address_unified")
    zip_sql = (
        f"SELECT u.zip5 AS zip5, u.npi::text AS npi, "
        f"array_agg(DISTINCT right(regexp_replace(coalesce(u.phone_number, ''), '\\D', '', 'g'), 10)) "
        f"FILTER (WHERE length(regexp_replace(coalesce(u.phone_number, ''), '\\D', '', 'g')) >= 10) AS phones "
        f"FROM {unified_rel} u "
        f"WHERE u.zip5 = ANY($1::varchar[]) AND u.npi IS NOT NULL "
        f"GROUP BY u.zip5, u.npi"
    )
    for zip_batch in batched(sorted(surnames_by_zip), _ZIP_BATCH_SIZE):
        await cancel_check()
        fetched = await driver.fetch(zip_sql, list(zip_batch))
        batch_npis = sorted({int(rec["npi"]) for rec in fetched if rec["npi"]})
        await _fetch_active_type1_npis(driver, schema, batch_npis, npi_cache_by_id, cancel_check)
        _index_zip_batch_candidates(fetched, surnames_by_zip, tokens_by_zip, npi_cache_by_id, index_by_kind)


async def load_reference_index_from_db(
    directory,
    offices_by_id: dict[str, dict[str, Any]],
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...],
    keys_by_office: dict[str, tuple[str | None, str | None]],
    cancel_check,
) -> dict[str, Any]:
    """Query entity_address_unified, address_alias_v1, and npi in bounded indexed read-only batches."""
    index_by_kind = empty_reference_index()
    if not clinician_entries or (_FACTORY.get() is None and _PUBLISHER.get() is None):
        return index_by_kind
    schema = directory._schema()
    storage_identifier(schema)
    npi_cache_by_id: dict[str, dict[str, Any] | None] = {}
    async with source_readonly_transaction(directory.db, isolation="read committed") as session:
        driver = await _copy_driver(session)
        has_tables = await driver.fetchval(
            "SELECT to_regclass($1) IS NOT NULL AND to_regclass($2) IS NOT NULL",
            f"{schema}.entity_address_unified",
            f"{schema}.npi",
        )
        if not has_tables:
            raise RuntimeError("medical_directory_npi_reference_tables_missing")
        has_alias = bool(await driver.fetchval("SELECT to_regclass($1) IS NOT NULL", f"{schema}.address_alias_v1"))
        unmatched_entries = await _query_address_and_premise_candidates(
            driver, schema, has_alias, clinician_entries, keys_by_office, index_by_kind, npi_cache_by_id, cancel_check
        )
        await _query_zip_candidates(
            driver, schema, offices_by_id, unmatched_entries, index_by_kind, npi_cache_by_id, cancel_check
        )
        after_zip_entries = _filter_unmatched_after_zip(offices_by_id, unmatched_entries, index_by_kind)
        await _query_name_fallback_candidates(
            driver, schema, after_zip_entries, index_by_kind, npi_cache_by_id, cancel_check
        )
    return index_by_kind
