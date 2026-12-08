# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Deterministic read-only Stage-2 NPPES NPI resolution for medical and dental Zelis clinicians."""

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
_SURNAME_BATCH_SIZE = 500
_ZIP_BATCH_SIZE = 500
_DIRECT_OFFICE_TIERS = frozenset(
    {
        "tier_1a_address_key",
        "tier_1b_premise_key",
        "tier_1a_compound_last",
        "tier_1b_compound_last",
    }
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


def _clean_str(mapping_by_field: dict[str, Any], field_name: str) -> str:
    raw_val = mapping_by_field.get(field_name)
    return str(raw_val).strip() if raw_val is not None else ""


def _clean_phone10(raw_phone: str) -> str:
    digits = re.sub(r"\D", "", raw_phone or "")[-10:]
    if len(digits) != 10 or digits[:3] in _TOLL_FREE_PREFIXES:
        return ""
    return digits


def is_dental_candidate(candidate_by_field: dict[str, Any]) -> bool:
    """Return whether an NPPES person candidate holds a dental taxonomy or DDS/DMD credential."""
    taxonomies = candidate_by_field.get("search_taxonomy_codes") or candidate_by_field.get("tax") or ()
    for code in taxonomies:
        code_str = str(code)
        if code_str.startswith(_DENTAL_TAXONOMY_PREFIXES) or code_str in _DENTAL_EXACT_TAXONOMIES:
            return True
    cred_raw = candidate_by_field.get("provider_credential_text") or candidate_by_field.get("cred") or ""
    cred_normalized = re.sub(r"\.", "", str(cred_raw).upper())
    cred_tokens = set(re.findall(r"[A-Z0-9]+", cred_normalized))
    return bool(cred_tokens & {"DDS", "DMD"})


def prepare_zelis_clinician_name(clinician_by_field: dict[str, Any]) -> ClinicianName:
    """Prepare normalized surname and given tokens from Zelis clinician name fields."""
    return prepare_clinician_name(
        _clean_str(clinician_by_field, "ProviderLastName"),
        _clean_str(clinician_by_field, "ProviderFirstName"),
        _clean_str(clinician_by_field, "ProviderMiddleName") or None,
    )


def _office_address_tuple(office_by_field: dict[str, Any]) -> tuple[str, str, str, str, str]:
    return (
        _clean_str(office_by_field, "Address1"),
        _clean_str(office_by_field, "Address2"),
        _clean_str(office_by_field, "City"),
        _clean_str(office_by_field, "State").upper(),
        _clean_str(office_by_field, "Zip")[:5],
    )


def compute_office_address_keys(offices_by_id: dict[str, dict[str, Any]]) -> dict[str, tuple[str, str]]:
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


def _office_decision_key(office_id: str, provider_id: str) -> tuple[str, str]:
    return (office_id, provider_id)


def _ak_candidates(office_id: str, keys_by_office: dict[str, tuple[str, str]], index_by_kind: dict[str, Any]):
    addr_key, _ = keys_by_office[office_id]
    cands = list(index_by_kind["cands_by_ak"].get(addr_key, ())) if addr_key else []
    if addr_key and (target_ak := index_by_kind["alias_by_ak"].get(addr_key)):
        cands.extend(index_by_kind["cands_by_ak"].get(target_ak, ()))
    return cands


def _match_office_pool(
    name: ClinicianName,
    sex: str,
    candidates: list[dict[str, Any]],
    *,
    is_dental: bool,
    prefix: str,
) -> tuple[str | None, str, dict[str, Any] | None]:
    if is_dental:
        primary_cands = [cand for cand in candidates if is_dental_candidate(cand)]
        exact_only_cands = [cand for cand in candidates if not is_dental_candidate(cand)]
    else:
        primary_cands = candidates
        exact_only_cands = []
    selection = select_office_clinician(name, primary_cands, sex=sex, exact_only=exact_only_cands)
    if selection.ambiguous:
        return None, "office_ambiguous", None
    if selection.candidate is None:
        return None, "unmatched", None
    npi = selection.candidate["npi"]
    if exact_only_cands and any(cand["npi"] == npi for cand in exact_only_cands):
        suffix = "supplemental_office"
    elif selection.rule == "exact":
        suffix = "address_key" if prefix == "tier_1a" else "premise_key"
    else:
        suffix = selection.rule
    return npi, f"{prefix}_{suffix}", dict(selection.candidate)


def _match_state_tiers(
    office_by_field: dict[str, Any],
    name: ClinicianName,
    sex: str,
    ref_by_kind: dict[str, Any],
    *,
    is_dental: bool,
) -> tuple[str | None, str, dict[str, Any] | None]:
    state = _clean_str(office_by_field, "State").upper()
    raw_cands = ref_by_kind["cands_by_state_last"].get((state, name.surname), ())
    exact_cands = [
        cand
        for cand in raw_cands
        if (not is_dental or is_dental_candidate(cand)) and classify_clinician_name(name, cand, context="exact")
    ]
    cand_by_npi = {cand["npi"]: cand for cand in exact_cands}
    phone10 = _clean_phone10(_clean_str(office_by_field, "ContactPhone"))
    if phone10:
        npi, is_ambig = select_unique_with_sex_tiebreak(
            exact_cands, lambda cand: phone10 in (cand.get("phones") or ()), sex
        )
        if npi is not None:
            return npi, "tier_2a_phone", cand_by_npi[npi]
        if is_ambig:
            return None, "ambiguous", None

    zip5 = _clean_str(office_by_field, "Zip")[:5]
    if zip5:
        npi, is_ambig = select_unique_with_sex_tiebreak(exact_cands, lambda cand: zip5 in (cand.get("zips") or ()), sex)
        if npi is not None:
            return npi, "tier_2b_zip5", cand_by_npi[npi]
        if is_ambig:
            return None, "ambiguous", None

    npi, is_ambig = select_unique_with_sex_tiebreak(exact_cands, lambda _cand: True, sex)
    if npi is not None:
        return npi, "tier_3_state_unique", cand_by_npi[npi]
    if is_ambig:
        return None, "ambiguous", None

    if zip5 and (toks := compound_lookup_tokens(name.surname_tokens, name.given_tokens)):
        tok_by_npi = {
            cand["npi"]: cand
            for tok in toks
            for cand in ref_by_kind["cands_by_state_tok"].get((state, tok), ())
            if (not is_dental or is_dental_candidate(cand))
            and zip5 in (cand.get("zips") or ())
            and classify_clinician_name(name, cand, context="zip")
        }
        npi, is_ambig = select_unique_with_sex_tiebreak(list(tok_by_npi.values()), lambda _cand: True, sex)
        if npi is not None:
            return npi, "tier_2b_compound_zip5", tok_by_npi[npi]
        if is_ambig:
            return None, "ambiguous", None

    return None, "unmatched", None


def _match_clinician_entry(
    pair: tuple[str, str],
    office_by_field: dict[str, Any],
    clinician_by_field: dict[str, Any],
    name: ClinicianName,
    keys_by_office: dict[str, tuple[str, str]],
    ref_by_kind: dict[str, Any],
) -> tuple[str | None, str, dict[str, Any] | None]:
    office_id, provider_id = pair
    decision_key = _office_decision_key(office_id, provider_id)
    if decision := ref_by_kind["office_decisions"].get(decision_key):
        return decision
    sex_raw = _clean_str(clinician_by_field, "ProviderSex").upper()
    sex_filter = sex_raw if sex_raw in {"M", "F"} else ""
    is_dental = bool(clinician_by_field.get("IsDental"))
    _, prem_key = keys_by_office[office_id]

    ak_cands = _ak_candidates(office_id, keys_by_office, ref_by_kind)
    npi, tier, cand = _match_office_pool(name, sex_filter, ak_cands, is_dental=is_dental, prefix="tier_1a")
    if npi is not None or tier == "office_ambiguous":
        return npi, tier, cand

    pk_cands = list(ref_by_kind["cands_by_pk"].get(prem_key, ())) if prem_key else []
    npi, tier, cand = _match_office_pool(name, sex_filter, pk_cands, is_dental=is_dental, prefix="tier_1b")
    if npi is not None or tier == "office_ambiguous":
        return npi, tier, cand

    return _match_state_tiers(office_by_field, name, sex_filter, ref_by_kind, is_dental=is_dental)


def _normalized_state_licenses(clinician_by_field: dict[str, Any]) -> tuple[str, ...]:
    licenses: list[str] = []
    for raw_license in sorted(clinician_by_field.get("Licenses") or ()):
        cleaned = re.sub(r"[^A-Z0-9]", "", str(raw_license or "").upper())
        digits = re.sub(r"\D", "", cleaned)
        if len(cleaned) >= 4 and digits and set(digits) != {"0"}:
            licenses.append(cleaned)
    return tuple(dict.fromkeys(licenses))


def _is_anchor_compatible_with_clinician(
    clinician_by_field: dict[str, Any], anchor_cand: dict[str, Any] | None
) -> bool:
    if not bool(clinician_by_field.get("IsDental")):
        return True
    return anchor_cand is not None and is_dental_candidate(anchor_cand)


def _propagate_license_anchors(clinician_entries, parsed_by_pair, provisional_by_pair) -> None:
    names_by_license: dict[tuple[str, str], list[ClinicianName]] = defaultdict(list)
    all_npis_by_license: dict[tuple[str, str], set[str]] = defaultdict(set)
    direct_anchors_by_identity: dict[tuple[str, str, str], dict[str, dict[str, Any] | None]] = defaultdict(dict)
    pending_entries: list[tuple[tuple[str, str], str, str, dict[str, Any], tuple[str, ...]]] = []

    for office_id, provider_id, state, clinician in clinician_entries:
        if not state:
            continue
        licenses = _normalized_state_licenses(clinician)
        if not licenses:
            continue
        pair = (office_id, provider_id)
        npi, tier, cand = provisional_by_pair[pair]
        for lic in licenses:
            lic_key = (state, lic)
            names_by_license[lic_key].append(parsed_by_pair[pair])
            if npi:
                all_npis_by_license[lic_key].add(npi)
            if npi and tier in _DIRECT_OFFICE_TIERS:
                direct_anchors_by_identity[state, provider_id, lic][npi] = cand
        if tier == "unmatched":
            pending_entries.append((pair, state, provider_id, clinician, licenses))

    for pair, state, provider_id, clinician, licenses in pending_entries:
        matched_npis: set[str] = set()
        for lic in licenses:
            lic_key = (state, lic)
            if len(all_npis_by_license.get(lic_key, ())) != 1:
                continue
            if not is_surname_group_compatible(names_by_license[lic_key]):
                continue
            anchors_by_npi = direct_anchors_by_identity.get((state, provider_id, lic))
            if not anchors_by_npi or len(anchors_by_npi) != 1:
                continue
            anchor_npi, anchor_cand = next(iter(anchors_by_npi.items()))
            if _is_anchor_compatible_with_clinician(clinician, anchor_cand):
                matched_npis.add(anchor_npi)
        if len(matched_npis) == 1:
            provisional_by_pair[pair] = (next(iter(matched_npis)), "tier_4_license_anchor", None)


def _has_compatible_anchor_middles(sibling_evidence) -> bool:
    middles = (middle for _, middle, _, _ in sibling_evidence if middle)
    for position in zip_longest(*middles, fillvalue=""):
        tokens = {token for token in position if token}
        if len({token[0] for token in tokens}) > 1 or sum(len(token) > 1 for token in tokens) > 1:
            return False
    return True


def _propagate_sibling_offices(clinician_entries, parsed_by_pair, provisional_by_pair) -> None:
    pending_by_key: dict[tuple[str, str, str], dict[tuple[str, str], tuple[tuple[str, ...], dict[str, Any]]]] = (
        defaultdict(dict)
    )
    for office_id, provider_id, state, clinician in clinician_entries:
        pair = (office_id, provider_id)
        last, _, given = parsed_by_pair[pair]
        if provisional_by_pair[pair][1] == "unmatched" and state and last and len(given) > 1 and len(given[1]) > 1:
            pending_by_key[state, last, given[0]][pair] = (tuple(given[1:]), clinician)
    if not pending_by_key:
        return
    anchors_by_key = defaultdict(list)
    for office_id, provider_id, state, _clinician in clinician_entries:
        pair = (office_id, provider_id)
        npi, tier, cand = provisional_by_pair[pair]
        last, _, given = parsed_by_pair[pair]
        key = (state, last, given[0]) if npi and given else None
        if key in pending_by_key:
            is_corroborated = tier in _DIRECT_OFFICE_TIERS and (
                cand is None or is_sibling_middle_compatible(given, cand)
            )
            anchors_by_key[key].append((npi, tuple(given[1:]), is_corroborated, cand))
    for key, sibling_evidence in anchors_by_key.items():
        npis = {npi for npi, _, _, _ in sibling_evidence}
        cand_by_middle = {middle: cand for _, middle, trusted, cand in sibling_evidence if trusted and middle}
        if len(npis) != 1 or not cand_by_middle or not _has_compatible_anchor_middles(sibling_evidence):
            continue
        chosen_npi = next(iter(npis))
        for pair, (middle, clinician) in pending_by_key[key].items():
            if middle in cand_by_middle and _is_anchor_compatible_with_clinician(clinician, cand_by_middle[middle]):
                provisional_by_pair[pair] = (chosen_npi, "tier_4_sibling_office", None)


def resolve_clinicians_from_reference_index(
    offices_by_id: dict[str, dict[str, Any]],
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...],
    keys_by_office: dict[str, tuple[str, str]],
    reference_index: dict[str, Any],
) -> list[tuple[str, str, str | None, str]]:
    """Apply deterministic tiered medical+dental NPI resolution without guessing on ambiguity."""
    parsed_by_pair: dict[tuple[str, str], ClinicianName] = {}
    provisional_by_pair: dict[tuple[str, str], tuple[str | None, str, dict[str, Any] | None]] = {}
    for office_id, provider_id, _state, clinician_by_field in clinician_entries:
        pair = (office_id, provider_id)
        name = prepare_zelis_clinician_name(clinician_by_field)
        parsed_by_pair[pair] = name
        provisional_by_pair[pair] = _match_clinician_entry(
            pair, offices_by_id[office_id], clinician_by_field, name, keys_by_office, reference_index
        )

    _propagate_license_anchors(clinician_entries, parsed_by_pair, provisional_by_pair)
    _propagate_sibling_offices(clinician_entries, parsed_by_pair, provisional_by_pair)

    surname_records_by_npi = defaultdict(list)
    for pair, (chosen_npi, _tier, _cand) in provisional_by_pair.items():
        if chosen_npi:
            surname_records_by_npi[chosen_npi].append(parsed_by_pair[pair])
    incompatible_npis = {npi for npi, names in surname_records_by_npi.items() if not is_surname_group_compatible(names)}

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


async def _load_active_type1_by_npis(
    driver, schema: str, npi_ints: list[int], cancel_check
) -> dict[str, dict[str, Any]]:
    npi_rel = storage_relation(schema, "npi")
    clinicians_by_npi: dict[str, dict[str, Any]] = {}
    for batch in batched(npi_ints, _NPI_BATCH_SIZE):
        await cancel_check()
        fetched = await driver.fetch(
            f"SELECT {_NPI_PERSON_COLUMNS} FROM {npi_rel} n WHERE n.npi = ANY($1::bigint[]) AND {_ACTIVE_TYPE1_SQL}",
            list(batch),
        )
        clinicians_by_npi.update((rec["npi"], dict(rec)) for rec in fetched)
    return clinicians_by_npi


async def _fetch_unified_keys(
    driver, schema: str, column: str, key_values: list[str], target_map, cancel_check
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
        distinct_npis = sorted({int(rec["npi"]) for rec in fetched if rec["k"]})
        if not distinct_npis:
            continue
        active_by_npi = await _load_active_type1_by_npis(driver, schema, distinct_npis, cancel_check)
        for rec in fetched:
            key_val, npi_val = rec["k"], rec["npi"]
            if not key_val or (key_val, npi_val) in seen_pairs:
                continue
            if (cand := active_by_npi.get(npi_val)) is not None:
                seen_pairs.add((key_val, npi_val))
                target_map[key_val].append(cand)


def _has_office_pool_decision(
    pair: tuple[str, str],
    clinician_by_field: dict[str, Any],
    name: ClinicianName,
    candidates: list[dict[str, Any]],
    prefix: str,
    index_by_kind: dict[str, Any],
) -> bool:
    office_id, provider_id = pair
    sex_raw = _clean_str(clinician_by_field, "ProviderSex").upper()
    sex_filter = sex_raw if sex_raw in {"M", "F"} else ""
    is_dental = bool(clinician_by_field.get("IsDental"))
    decision = _match_office_pool(name, sex_filter, candidates, is_dental=is_dental, prefix=prefix)
    if decision[1] == "unmatched":
        return False
    index_by_kind["office_decisions"][_office_decision_key(office_id, provider_id)] = decision
    return True


async def _query_address_candidates(
    driver, schema_opts: tuple[str, bool], clinician_entries, keys_by_office, index_by_kind, cancel_check
) -> None:
    schema, has_alias = schema_opts
    needed_aks = sorted({ak for oid, _pid, _st, _clin in clinician_entries if (ak := keys_by_office[oid][0])})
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
    await _fetch_unified_keys(driver, schema, "address_key", expanded_aks, index_by_kind["cands_by_ak"], cancel_check)

    needed_pks: set[str] = set()
    for office_id, provider_id, _st, clinician_by_field in clinician_entries:
        ak_cands = _ak_candidates(office_id, keys_by_office, index_by_kind)
        name = prepare_zelis_clinician_name(clinician_by_field)
        if not _has_office_pool_decision(
            (office_id, provider_id), clinician_by_field, name, ak_cands, "tier_1a", index_by_kind
        ):
            if prem_key := keys_by_office[office_id][1]:
                needed_pks.add(prem_key)
    await _fetch_unified_keys(
        driver, schema, "premise_key", sorted(needed_pks), index_by_kind["cands_by_pk"], cancel_check
    )


def _surnames_and_tokens_needed(offices_by_id, clinician_entries, keys_by_office, index_by_kind):
    surnames_by_state: dict[str, set[str]] = defaultdict(set)
    tokens_by_state: dict[str, set[str]] = defaultdict(set)
    tokens_by_state_zip: dict[str, dict[str, set[str]]] = defaultdict(lambda: defaultdict(set))
    for office_id, provider_id, state, clinician_by_field in clinician_entries:
        name = prepare_zelis_clinician_name(clinician_by_field)
        if not state or not name.surname:
            continue
        decision_key = _office_decision_key(office_id, provider_id)
        if decision_key in index_by_kind["office_decisions"]:
            continue
        _, prem_key = keys_by_office[office_id]
        pk_cands = list(index_by_kind["cands_by_pk"].get(prem_key, ())) if prem_key else []
        if _has_office_pool_decision(
            (office_id, provider_id), clinician_by_field, name, pk_cands, "tier_1b", index_by_kind
        ):
            continue
        surnames_by_state[state].add(name.surname)
        if zip5 := _clean_str(offices_by_id[office_id], "Zip")[:5]:
            toks = compound_lookup_tokens(name.surname_tokens, name.given_tokens)
            if toks:
                tokens_by_state[state].update(toks)
                tokens_by_state_zip[state][zip5].update(toks)
    return surnames_by_state, tokens_by_state, tokens_by_state_zip


def _index_state_candidate(
    loc_rec,
    surnames_by_state,
    tokens_by_state,
    index_by_kind,
    seen_last: set[tuple[str, str, str]],
    seen_tok: set[tuple[str, str, str]],
    *,
    include_exact_surname: bool = True,
) -> None:
    state = loc_rec["st"]
    npi_val = loc_rec["npi"]
    cand_by_field = dict(loc_rec)
    if include_exact_surname:
        state_surnames = surnames_by_state.get(state, ())
        for lk in ("provider_last_name", "provider_other_last_name"):
            surname = "".join(clean_surname_tokens(cand_by_field.get(lk)))
            if surname and surname in state_surnames and (state, surname, npi_val) not in seen_last:
                seen_last.add((state, surname, npi_val))
                index_by_kind["cands_by_state_last"][state, surname].append(cand_by_field)
    state_tokens = tokens_by_state.get(state, ())
    if not state_tokens:
        return
    cand_toks: set[str] = set()
    for lk, mk in (
        ("provider_last_name", "provider_middle_name"),
        ("provider_other_last_name", "provider_other_middle_name"),
    ):
        cand_toks.update(meaningful_surname_tokens(clean_surname_tokens(cand_by_field.get(lk))))
        cand_toks.update(tok for tok in clean_name_tokens(cand_by_field.get(mk)) if len(tok) >= 3)
    for tok in sorted(cand_toks & set(state_tokens)):
        if (state, tok, npi_val) not in seen_tok:
            seen_tok.add((state, tok, npi_val))
            index_by_kind["cands_by_state_tok"][state, tok].append(cand_by_field)


def _state_loc_select_sql(npi_rel: str, unified_rel: str) -> str:
    return (
        f"SELECT {_NPI_PERSON_COLUMNS}, upper(btrim(u.state_code)) AS st, "
        f"array_agg(DISTINCT u.zip5) FILTER (WHERE u.zip5 IS NOT NULL) AS zips, "
        f"array_agg(DISTINCT right(regexp_replace(coalesce(u.phone_number, ''), '\\D', '', 'g'), 10)) "
        f"FILTER (WHERE length(regexp_replace(coalesce(u.phone_number, ''), '\\D', '', 'g')) >= 10) AS phones "
        f"FROM {unified_rel} u JOIN {npi_rel} n ON n.npi = u.npi "
    )


_SURNAME_TITLE_SQL_RE = r" (?:DDS|DMD|MD|MS|MSD|PHD|PC|PLLC|INC|LLC|JR|SR|II|III|IV|V) "


def _normalized_surname_sql(column_expr: str) -> str:
    spaced = (
        f"replace(' ' || regexp_replace(normalize(upper(coalesce({column_expr}, '')), NFC), "
        f"'[[:space:][:punct:][:cntrl:]]+', ' ', 'g') || ' ', ' ', '  ')"
    )
    return f"replace(regexp_replace({spaced}, '{_SURNAME_TITLE_SQL_RE}', '', 'g'), ' ', '')"


def _token_overlap_clause(column_expr: str) -> str:
    return (
        f"string_to_array(btrim(regexp_replace(normalize(upper(coalesce({column_expr}, '')), NFC), "
        f"'[[:space:][:punct:][:cntrl:]]+', ' ', 'g')), ' ') && $3::text[]"
    )


async def _query_zip_token_candidates(
    driver,
    sql_base: str,
    tokens_by_state_zip: dict[str, dict[str, set[str]]],
    surnames_by_state,
    tokens_by_state,
    index_by_kind,
    seen_sets: tuple[set[tuple[str, str, str]], set[tuple[str, str, str]]],
    cancel_check,
) -> None:
    seen_last, seen_tok = seen_sets
    token_filter = " OR ".join(
        _token_overlap_clause(col)
        for col in (
            "n.provider_last_name",
            "n.provider_other_last_name",
            "n.provider_middle_name",
            "n.provider_other_middle_name",
        )
    )
    zip_sql = (
        f"{sql_base}"
        f"WHERE upper(btrim(u.state_code)) = $1 AND u.zip5 = ANY($2::varchar[]) AND {_ACTIVE_TYPE1_SQL} "
        f"AND ({token_filter}) "
        f"GROUP BY n.npi, upper(btrim(u.state_code))"
    )
    for state, tokens_by_zip in sorted(tokens_by_state_zip.items()):
        for zip_batch in batched(sorted(tokens_by_zip), _ZIP_BATCH_SIZE):
            batch_tokens = sorted(set().union(*(tokens_by_zip[zip5] for zip5 in zip_batch)))
            for tok_batch in batched(batch_tokens, _SURNAME_BATCH_SIZE):
                await cancel_check()
                for loc_rec in await driver.fetch(zip_sql, state, list(zip_batch), list(tok_batch)):
                    _index_state_candidate(
                        loc_rec,
                        surnames_by_state,
                        tokens_by_state,
                        index_by_kind,
                        seen_last,
                        seen_tok,
                        include_exact_surname=False,
                    )


async def _query_state_candidates(
    driver, schema: str, offices_by_id, clinician_entries, keys_by_office, index_by_kind, cancel_check
) -> None:
    surnames_by_state, tokens_by_state, tokens_by_state_zip = _surnames_and_tokens_needed(
        offices_by_id, clinician_entries, keys_by_office, index_by_kind
    )
    if not surnames_by_state and not tokens_by_state_zip:
        return
    npi_rel = storage_relation(schema, "npi")
    unified_rel = storage_relation(schema, "entity_address_unified")
    sql_base = _state_loc_select_sql(npi_rel, unified_rel)
    norm_last_sql = _normalized_surname_sql("n.provider_last_name")
    norm_other_last_sql = _normalized_surname_sql("n.provider_other_last_name")
    surname_sql = (
        f"{sql_base}"
        f"WHERE upper(btrim(u.state_code)) = $1 AND {_ACTIVE_TYPE1_SQL} "
        f"AND ({norm_last_sql} = ANY($2::text[]) OR {norm_other_last_sql} = ANY($2::text[])) "
        f"GROUP BY n.npi, upper(btrim(u.state_code))"
    )
    seen_last_keys: set[tuple[str, str, str]] = set()
    seen_token_keys: set[tuple[str, str, str]] = set()
    for state in sorted(surnames_by_state):
        for batch in batched(sorted(surnames_by_state[state]), _SURNAME_BATCH_SIZE):
            await cancel_check()
            for loc_rec in await driver.fetch(surname_sql, state, list(batch)):
                _index_state_candidate(
                    loc_rec, surnames_by_state, tokens_by_state, index_by_kind, seen_last_keys, seen_token_keys
                )
    if tokens_by_state_zip:
        await _query_zip_token_candidates(
            driver,
            sql_base,
            tokens_by_state_zip,
            surnames_by_state,
            tokens_by_state,
            index_by_kind,
            (seen_last_keys, seen_token_keys),
            cancel_check,
        )


async def load_reference_index_from_db(
    directory,
    offices_by_id: dict[str, dict[str, Any]],
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...],
    keys_by_office: dict[str, tuple[str, str]],
    cancel_check,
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
        await _query_address_candidates(
            driver, (schema, bool(has_alias)), clinician_entries, keys_by_office, index_by_kind, cancel_check
        )
        await _query_state_candidates(
            driver, schema, offices_by_id, clinician_entries, keys_by_office, index_by_kind, cancel_check
        )
    return index_by_kind
