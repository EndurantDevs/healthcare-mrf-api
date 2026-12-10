# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Deterministic set-based general medical clinician NPI resolution via canonical office address keys."""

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
_SURNAME_BATCH_SIZE = 500
_MEDICAL_CREDENTIAL_SUFFIX_RE = re.compile(
    r"(?:,?\s*\b(?:M\.?D\.?|D\.?O\.?|C\.?R\.?N\.?P\.?|C\.?R\.?N\.?A\.?|P\.?A\.?-?C\.?|N\.?P\.?|"
    r"D\.?N\.?P\.?|F\.?N\.?P\.?|D\.?C\.?|D\.?P\.?M\.?|O\.?D\.?|D\.?D\.?S\.?|D\.?M\.?D\.?|"
    r"P\.?H\.?D\.?|P\.?S\.?Y\.?D\.?|L\.?C\.?S\.?W\.?|L\.?P\.?C\.?|D\.?P\.?T\.?|P\.?T\.?|"
    r"O\.?T\.?|C\.?N\.?M\.?|A\.?U\.?D\.?|S\.?L\.?P\.?|B\.?C\.?B\.?A\.?|R\.?D\.?|R\.?N\.?)\b\.?)+$",
    re.IGNORECASE,
)
_ACTIVE_TYPE1_MEDICAL_SQL = (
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


def _field_text(entry_by_field: dict[str, Any], field: str) -> str:
    raw = entry_by_field.get(field)
    return str(raw).strip() if raw is not None else ""


def _strip_medical_credentials(raw_part: str) -> str:
    return _MEDICAL_CREDENTIAL_SUFFIX_RE.sub("", (raw_part or "").strip()).strip(" ,")


def prepare_medical_clinician_name(clinician_by_field: dict[str, Any]):
    """Prepare normalized surname and given tokens from medical clinician name fields."""
    last_name = _field_text(clinician_by_field, "ProviderLastName")
    first_name = _strip_medical_credentials(_field_text(clinician_by_field, "ProviderFirstName"))
    return prepare_clinician_name(last_name, first_name)


def _office_address_tuple(office_by_field: dict[str, Any]) -> tuple[str, str, str, str, str]:
    return (
        _field_text(office_by_field, "Address1"),
        _field_text(office_by_field, "Address2"),
        _field_text(office_by_field, "City"),
        _field_text(office_by_field, "State").upper(),
        _field_text(office_by_field, "Zip")[:5],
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


def _clean_phone10(raw_phone: str) -> str:
    digits = re.sub(r"\D", "", raw_phone or "")[-10:]
    if len(digits) != 10 or digits[:3] in _TOLL_FREE_PREFIXES:
        return ""
    return digits


def _cand_by_npi(candidates) -> dict[str, dict[str, Any]]:
    return {cand["npi"]: cand for cand in candidates}


def _office_decision_key(office_id: str, clinician_by_field: dict[str, Any]) -> tuple[str, str, str, str]:
    return (
        office_id,
        _field_text(clinician_by_field, "ProviderLastName"),
        _field_text(clinician_by_field, "ProviderFirstName"),
        _field_text(clinician_by_field, "ProviderSex").upper(),
    )


def _match_office_pool(name, sex: str, candidates: list[dict[str, Any]], prefix: str):
    selection = select_office_clinician(name, candidates, sex=sex)
    if selection.ambiguous:
        return None, "office_ambiguous", None
    if selection.candidate is None:
        return None, "unmatched", None
    if selection.rule == "exact":
        suffix = "address_key" if prefix == "tier_1a" else "premise_key"
    else:
        suffix = selection.rule or "office"
    return selection.candidate["npi"], f"{prefix}_{suffix}", selection.candidate


def _ak_candidates(
    office_id: str,
    keys_by_office: dict[str, tuple[str, str]],
    index_by_kind: dict[str, Any],
) -> list[dict[str, Any]]:
    addr_key, _ = keys_by_office[office_id]
    cands = list(index_by_kind["cands_by_ak"].get(addr_key, ())) if addr_key else []
    if addr_key and (target_ak := index_by_kind["alias_by_ak"].get(addr_key)):
        cands.extend(index_by_kind["cands_by_ak"].get(target_ak, ()))
    return cands


def _match_state_tiers(office_by_field: dict[str, Any], name, sex: str, ref_by_kind: dict[str, Any]):
    state = _field_text(office_by_field, "State").upper()
    exact_cands = [
        cand
        for cand in ref_by_kind["cands_by_state_last"].get((state, name.surname), ())
        if classify_clinician_name(name, cand, context="exact")
    ]
    cands_by_npi = _cand_by_npi(exact_cands)
    phone10 = _clean_phone10(_field_text(office_by_field, "ContactPhone"))
    if phone10:
        npi, is_ambig = select_unique_with_sex_tiebreak(
            exact_cands, lambda cand: phone10 in (cand.get("phones") or ()), sex
        )
        if npi is not None:
            return npi, "tier_2a_phone", cands_by_npi[npi]
        if is_ambig:
            return None, "ambiguous", None

    zip5 = _field_text(office_by_field, "Zip")[:5]
    if zip5:
        npi, is_ambig = select_unique_with_sex_tiebreak(exact_cands, lambda cand: zip5 in (cand.get("zips") or ()), sex)
        if npi is not None:
            return npi, "tier_2b_zip5", cands_by_npi[npi]
        if is_ambig:
            return None, "ambiguous", None

    npi, is_ambig = select_unique_with_sex_tiebreak(exact_cands, lambda _cand: True, sex)
    if npi is not None:
        return npi, "tier_3_state_unique", cands_by_npi[npi]
    if is_ambig:
        return None, "ambiguous", None

    return _match_compound_zip_tier(state, zip5, name, sex, ref_by_kind)


def _match_compound_zip_tier(state: str, zip5: str, name, sex: str, ref_by_kind: dict[str, Any]):
    if not zip5:
        return None, "unmatched", None
    toks = compound_lookup_tokens(name.surname_tokens, name.given_tokens)
    if not toks:
        return None, "unmatched", None
    tok_by_npi = _cand_by_npi(
        cand
        for tok in toks
        for cand in ref_by_kind["cands_by_state_tok"].get((state, tok), ())
        if zip5 in (cand.get("zips") or ()) and classify_clinician_name(name, cand, context="zip")
    )
    npi, is_ambig = select_unique_with_sex_tiebreak(list(tok_by_npi.values()), lambda _cand: True, sex)
    if npi is not None:
        return npi, "tier_2b_compound_zip5", tok_by_npi[npi]
    if is_ambig:
        return None, "ambiguous", None
    return None, "unmatched", None


def _match_clinician_entry(
    office_id: str,
    office_by_field: dict[str, Any],
    clinician_by_field: dict[str, Any],
    name,
    keys_by_office: dict[str, tuple[str, str]],
    ref_by_kind: dict[str, Any],
):
    decision_key = _office_decision_key(office_id, clinician_by_field)
    if decision := ref_by_kind["office_decisions"].get(decision_key):
        return decision
    sex = _field_text(clinician_by_field, "ProviderSex").upper()
    sex_filter = sex if sex in {"M", "F"} else ""
    ak_cands = _ak_candidates(office_id, keys_by_office, ref_by_kind)
    npi, tier, cand = _match_office_pool(name, sex_filter, ak_cands, "tier_1a")
    if npi is not None or tier == "office_ambiguous":
        return npi, tier, cand

    _, prem_key = keys_by_office[office_id]
    pk_cands = ref_by_kind["cands_by_pk"].get(prem_key, ()) if prem_key else ()
    npi, tier, cand = _match_office_pool(name, sex_filter, list(pk_cands), "tier_1b")
    if npi is not None or tier == "office_ambiguous":
        return npi, tier, cand

    return _match_state_tiers(office_by_field, name, sex_filter, ref_by_kind)


def _propagate_provider_id_anchors(clinician_entries, parsed_by_pair, provisional_by_pair) -> None:
    pending_by_key = defaultdict(list)
    names_by_key = defaultdict(list)
    anchors_by_key = defaultdict(set)
    for office_id, provider_id, state, _clinician in clinician_entries:
        pair = (office_id, provider_id)
        key = (state, provider_id)
        names_by_key[key].append(parsed_by_pair[pair])
        npi, tier, _cand = provisional_by_pair[pair]
        if tier == "unmatched":
            pending_by_key[key].append(pair)
        elif npi and tier in _DIRECT_OFFICE_TIERS:
            anchors_by_key[key].add(npi)
    for key, pairs in pending_by_key.items():
        anchor_npis = anchors_by_key.get(key)
        if not anchor_npis or len(anchor_npis) != 1 or not is_surname_group_compatible(names_by_key[key]):
            continue
        chosen_npi = next(iter(anchor_npis))
        for pair in pairs:
            provisional_by_pair[pair] = (chosen_npi, "tier_4_provider_id", None)


def _has_compatible_anchor_middles(sibling_evidence) -> bool:
    middles = (middle for _, middle, _ in sibling_evidence if middle)
    for position in zip_longest(*middles, fillvalue=""):
        tokens = {token for token in position if token}
        if len({token[0] for token in tokens}) > 1 or sum(len(token) > 1 for token in tokens) > 1:
            return False
    return True


def _propagate_sibling_offices(clinician_entries, parsed_by_pair, provisional_by_pair) -> None:
    pending_by_key: dict[tuple[str, str, str], dict[tuple[str, str], tuple[str, ...]]] = defaultdict(dict)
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
        if not npi or not given:
            continue
        key = (state, last, given[0])
        if key in pending_by_key:
            is_corroborated = tier in _DIRECT_OFFICE_TIERS and (
                cand is None or is_sibling_middle_compatible(given, cand)
            )
            anchors_by_key[key].add((npi, tuple(given[1:]), is_corroborated))
    for key, sibling_evidence in anchors_by_key.items():
        npis = {npi for npi, _, _ in sibling_evidence}
        middles = {middle for _, middle, trusted in sibling_evidence if trusted and middle}
        if len(npis) != 1 or not middles or not _has_compatible_anchor_middles(sibling_evidence):
            continue
        chosen_npi = next(iter(npis))
        for pair, middle in pending_by_key[key].items():
            if middle in middles:
                provisional_by_pair[pair] = (chosen_npi, "tier_4_sibling_office", None)


def resolve_medical_clinicians_from_index(
    offices_by_id: dict[str, dict[str, Any]],
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...],
    keys_by_office: dict[str, tuple[str, str]],
    reference_index: dict[str, Any],
) -> list[tuple[str, str, str | None, str]]:
    """Apply deterministic tiered general medical NPI resolution without guessing on ambiguity."""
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
        "cands_by_state_last": defaultdict(list),
        "cands_by_state_tok": defaultdict(list),
    }


def _has_recorded_office_decision(
    office_id: str,
    clinician_by_field: dict[str, Any],
    name,
    cands: list[dict[str, Any]],
    prefix: str,
    index_by_kind: dict[str, Any],
) -> bool:
    sex = _field_text(clinician_by_field, "ProviderSex").upper()
    sex_filter = sex if sex in {"M", "F"} else ""
    decision = _match_office_pool(name, sex_filter, cands, prefix)
    if decision[1] == "unmatched":
        return False
    index_by_kind["office_decisions"][_office_decision_key(office_id, clinician_by_field)] = decision
    return True


async def _fetch_unified_address_candidates(
    driver,
    schema: str,
    column: str,
    key_values: list[str],
    target_by_key: dict[str, list[dict[str, Any]]],
    cancel_check,
) -> None:
    if not key_values:
        return
    unified_rel = storage_relation(schema, "entity_address_unified")
    npi_rel = storage_relation(schema, "npi")
    col_ident = storage_identifier(column)
    seen_pairs: set[tuple[str, str]] = set()
    sql = (
        f"SELECT DISTINCT u.{col_ident}::text AS k, {_NPI_PERSON_COLUMNS} "
        f"FROM {unified_rel} u "
        f"JOIN {npi_rel} n ON n.npi = u.npi "
        f"WHERE u.{col_ident} = ANY($1::uuid[]) AND u.npi IS NOT NULL AND {_ACTIVE_TYPE1_MEDICAL_SQL}"
    )
    for batch in batched(key_values, _ADDRESS_BATCH_SIZE):
        await cancel_check()
        for rec in await driver.fetch(sql, list(batch)):
            key_val, npi_val = rec["k"], rec["npi"]
            if not key_val or (key_val, npi_val) in seen_pairs:
                continue
            seen_pairs.add((key_val, npi_val))
            target_by_key[key_val].append(dict(rec))


async def _query_address_candidates(
    driver,
    schema: str,
    has_alias: bool,
    clinician_entries,
    keys_by_office: dict[str, tuple[str, str]],
    index_by_kind: dict[str, Any],
    cancel_check,
) -> None:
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
    await _fetch_unified_address_candidates(
        driver, schema, "address_key", expanded_aks, index_by_kind["cands_by_ak"], cancel_check
    )
    needed_pks: set[str] = set()
    for office_id, _pid, _st, clinician_by_field in clinician_entries:
        ak_cands = _ak_candidates(office_id, keys_by_office, index_by_kind)
        name = prepare_medical_clinician_name(clinician_by_field)
        if not _has_recorded_office_decision(office_id, clinician_by_field, name, ak_cands, "tier_1a", index_by_kind):
            if prem_key := keys_by_office[office_id][1]:
                needed_pks.add(prem_key)
    await _fetch_unified_address_candidates(
        driver, schema, "premise_key", sorted(needed_pks), index_by_kind["cands_by_pk"], cancel_check
    )


_SURNAME_TITLE_TOKEN_PATTERN = " (DDS|DMD|MD|MS|MSD|PHD|PC|PLLC|INC|LLC|JR|SR|II|III|IV|V) "


def _normalized_surname_sql(col_expr: str) -> str:
    spaced = (
        f"replace(' ' || regexp_replace(upper(coalesce({col_expr}, '')), '[^A-Z0-9]+', ' ', 'g') || ' ', ' ', '  ')"
    )
    return f"replace(regexp_replace({spaced}, '{_SURNAME_TITLE_TOKEN_PATTERN}', '', 'g'), ' ', '')"


def _surnames_and_tokens_needed(offices_by_id, clinician_entries, keys_by_office, index_by_kind):
    surnames_by_state: dict[str, set[str]] = defaultdict(set)
    tokens_by_state: dict[str, set[str]] = defaultdict(set)
    prefilter_by_state: dict[str, set[str]] = defaultdict(set)
    zips_by_state: dict[str, set[str]] = defaultdict(set)
    for office_id, _pid, state, clinician_by_field in clinician_entries:
        name = prepare_medical_clinician_name(clinician_by_field)
        if not state or not name.surname:
            continue
        decision_key = _office_decision_key(office_id, clinician_by_field)
        if decision_key in index_by_kind["office_decisions"]:
            continue
        _, prem_key = keys_by_office[office_id]
        pk_cands = index_by_kind["cands_by_pk"].get(prem_key, ()) if prem_key else ()
        if _has_recorded_office_decision(office_id, clinician_by_field, name, list(pk_cands), "tier_1b", index_by_kind):
            continue
        surnames_by_state[state].add(name.surname)
        prefilter_by_state[state].update(meaningful_surname_tokens(name.surname_tokens) or name.surname_tokens)
        if zip5 := _field_text(offices_by_id[office_id], "Zip")[:5]:
            zips_by_state[state].add(zip5)
            tokens_by_state[state].update(compound_lookup_tokens(name.surname_tokens, name.given_tokens))
    return surnames_by_state, tokens_by_state, prefilter_by_state, zips_by_state


def _index_state_candidate(
    cand_by_field: dict[str, Any],
    state: str,
    wanted_surnames: set[str],
    wanted_tokens: set[str],
    index_by_kind: dict[str, Any],
) -> None:
    surnames = {
        surname
        for col_name in ("provider_last_name", "provider_other_last_name")
        if (surname := "".join(clean_surname_tokens(cand_by_field.get(col_name)))) in wanted_surnames
    }
    for surname in surnames:
        index_by_kind["cands_by_state_last"][state, surname].append(cand_by_field)
    if wanted_tokens:
        cand_toks: set[str] = set()
        for last_col, mid_col in (
            ("provider_last_name", "provider_middle_name"),
            ("provider_other_last_name", "provider_other_middle_name"),
        ):
            cand_toks.update(meaningful_surname_tokens(clean_surname_tokens(cand_by_field.get(last_col))))
            cand_toks.update(tok for tok in clean_name_tokens(cand_by_field.get(mid_col)) if len(tok) >= 3)
        for tok in cand_toks & wanted_tokens:
            index_by_kind["cands_by_state_tok"][state, tok].append(cand_by_field)


def _build_state_medical_sql(schema: str) -> str:
    unified_rel = storage_relation(schema, "entity_address_unified")
    npi_rel = storage_relation(schema, "npi")
    norm_last_sql = _normalized_surname_sql("n.provider_last_name")
    norm_other_last_sql = _normalized_surname_sql("n.provider_other_last_name")
    surname_match_sql = (
        f"{norm_last_sql} = ANY($2::text[]) "
        f"OR {norm_other_last_sql} = ANY($2::text[]) "
        "OR regexp_split_to_array(upper(coalesce(n.provider_last_name, '')), '[^A-Z0-9]+') && $2::text[] "
        "OR regexp_split_to_array(upper(coalesce(n.provider_other_last_name, '')), '[^A-Z0-9]+') && $2::text[]"
    )
    middle_match_sql = (
        "regexp_split_to_array(upper(coalesce(n.provider_middle_name, '')), '[^A-Z0-9]+') && $2::text[] "
        "OR regexp_split_to_array(upper(coalesce(n.provider_other_middle_name, '')), '[^A-Z0-9]+') && $2::text[]"
    )
    return (
        f"SELECT {_NPI_PERSON_COLUMNS}, "
        f"array_agg(DISTINCT u.zip5) FILTER (WHERE u.zip5 IS NOT NULL) AS zips, "
        f"array_agg(DISTINCT right(regexp_replace(coalesce(u.phone_number, ''), '\\D', '', 'g'), 10)) "
        f"FILTER (WHERE length(regexp_replace(coalesce(u.phone_number, ''), '\\D', '', 'g')) >= 10) AS phones "
        f"FROM {unified_rel} u "
        f"JOIN {npi_rel} n ON n.npi = u.npi "
        f"WHERE n.npi = ANY($4::bigint[]) AND upper(btrim(u.state_code)) = $1 AND {_ACTIVE_TYPE1_MEDICAL_SQL} "
        f"AND ({surname_match_sql} OR {middle_match_sql}) "
        f"GROUP BY n.npi, n.provider_last_name, n.provider_first_name, n.provider_middle_name, "
        f"n.provider_other_last_name, n.provider_other_first_name, n.provider_other_middle_name, n.provider_sex_code "
        f"HAVING ({surname_match_sql}) OR bool_or(u.zip5 = ANY($3::text[]))"
    )


async def _query_state_medical_candidates(
    driver,
    schema: str,
    offices_by_id: dict[str, dict[str, Any]],
    clinician_entries,
    keys_by_office: dict[str, tuple[str, str]],
    index_by_kind: dict[str, Any],
    cancel_check,
) -> None:
    surnames_by_state, tokens_by_state, prefilter_by_state, zips_by_state = _surnames_and_tokens_needed(
        offices_by_id, clinician_entries, keys_by_office, index_by_kind
    )
    if not surnames_by_state and not tokens_by_state:
        return
    states = sorted(set(surnames_by_state) | set(tokens_by_state))
    await cancel_check()
    # One scan finds the people in every state. Without it, each batch compares names with all people nationwide.
    npis_by_state = {
        rec["state"]: rec["npis"]
        for rec in await driver.fetch(
            "SELECT upper(btrim(state_code)) AS state, array_agg(DISTINCT npi) AS npis "
            f"FROM {storage_relation(schema, 'entity_address_unified')} "
            "WHERE npi IS NOT NULL AND upper(btrim(state_code)) = ANY($1::text[]) GROUP BY 1",
            states,
        )
    }
    sql = _build_state_medical_sql(schema)
    for state in states:
        wanted_surnames = surnames_by_state.get(state, set())
        wanted_tokens = tokens_by_state.get(state, set())
        state_zips = sorted(zips_by_state.get(state, set()))
        lookup_keys = sorted(wanted_surnames | wanted_tokens | prefilter_by_state.get(state, set()))
        seen_npis: set[str] = set()
        for batch in batched(lookup_keys, _SURNAME_BATCH_SIZE):
            await cancel_check()
            for rec in await driver.fetch(sql, state, list(batch), state_zips, npis_by_state.get(state, [])):
                npi_val = rec["npi"]
                if npi_val in seen_npis:
                    continue
                seen_npis.add(npi_val)
                _index_state_candidate(dict(rec), state, wanted_surnames, wanted_tokens, index_by_kind)


async def load_medical_reference_index_from_db(
    directory,
    offices_by_id: dict[str, dict[str, Any]],
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...],
    keys_by_office: dict[str, tuple[str, str]],
    cancel_check,
) -> dict[str, Any]:
    """Query entity_address_unified, address_alias_v1, and active Type 1 medical NPIs read-only."""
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
            driver, schema, bool(has_alias), clinician_entries, keys_by_office, index_by_kind, cancel_check
        )
        await _query_state_medical_candidates(
            driver, schema, offices_by_id, clinician_entries, keys_by_office, index_by_kind, cancel_check
        )
    return index_by_kind
