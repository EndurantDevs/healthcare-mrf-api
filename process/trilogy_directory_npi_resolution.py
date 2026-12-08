# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Deterministic set-based general medical Type 1 NPI resolution via canonical office address keys."""

from __future__ import annotations

import re
from collections import defaultdict
from itertools import batched, combinations, zip_longest
from typing import Any

from db.plan_release_storage import storage_identifier, storage_relation
from process.clinician_name_matching import (
    ClinicianName,
    classify_clinician_name,
    clean_name_tokens,
    clean_surname_tokens,
    compound_lookup_tokens,
    is_given_sequence_compatible,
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
from process.trilogy_directory_contract import clean_text

_TOLL_FREE_PREFIXES = frozenset({"800", "888", "877", "866", "855", "844", "833"})
_ADDRESS_BATCH_SIZE = 2000
_NPI_BATCH_SIZE = 2000
_STATE_SURNAME_BATCH_SIZE = 500
_ZIP_BATCH_SIZE = 500
_CREDENTIAL_ALTERNATIVES = (
    r"M\.?D\.?|D\.?O\.?|N\.?P\.?|P\.?A\.?-?C?|F\.?N\.?P\.?|D\.?N\.?P\.?|A\.?P\.?R\.?N\.?|"
    r"D\.?P\.?M\.?|D\.?C\.?|O\.?D\.?|D\.?D\.?S\.?|D\.?M\.?D\.?|P\.?H\.?D\.?|P\.?S\.?Y\.?D\.?|"
    r"L\.?C\.?S\.?W\.?|L\.?M\.?S\.?W\.?|L\.?P\.?C\.?|L\.?M\.?F\.?T\.?|C\.?R\.?N\.?A\.?|C\.?N\.?M\.?|"
    r"P\.?T\.?|D\.?P\.?T\.?|O\.?T\.?|S\.?L\.?P\.?|A\.?U\.?D\.?|R\.?D\.?|R\.?N\.?|"
    r"F\.?A\.?C\.?S\.?|F\.?A\.?C\.?C\.?|F\.?A\.?C\.?P\.?|F\.?A\.?A\.?P\.?|F\.?A\.?A\.?O\.?"
)
_MEDICAL_CREDENTIAL_SUFFIX_RE = re.compile(rf"(?:,?\s*\b(?:{_CREDENTIAL_ALTERNATIVES})\b\.?)+$", re.IGNORECASE)
_TRAILING_SURNAME_CREDENTIAL_RE = re.compile(rf"(?:,|\s)+\b(?:{_CREDENTIAL_ALTERNATIVES})\b\.?$", re.IGNORECASE)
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


def _strip_medical_credentials(raw_part: str) -> str:
    return _MEDICAL_CREDENTIAL_SUFFIX_RE.sub("", str(raw_part or "").strip()).strip(" ,")


def _strip_surname_credentials(raw_surname: str) -> str:
    trimmed = str(raw_surname or "").strip(" ,")
    while trimmed:
        match = _TRAILING_SURNAME_CREDENTIAL_RE.search(trimmed)
        if match is None:
            break
        prefix = trimmed[: match.start()].strip(" ,")
        if not prefix:
            break
        matched_suffix = match.group(0)
        token = matched_suffix.lstrip(" ,").rstrip(".")
        if token.replace(".", "").upper() == "DO" and not (
            "," in matched_suffix or "." in matched_suffix or token == "DO"
        ):
            break
        trimmed = prefix
    return trimmed


def prepare_medical_clinician_name(clinician_by_field: dict[str, Any]) -> ClinicianName:
    """Prepare normalized surname and given tokens from Trilogy clinician name fields."""
    last_name = _strip_surname_credentials(clean_text(clinician_by_field, "ProviderLastName"))
    first_name = _strip_medical_credentials(clean_text(clinician_by_field, "ProviderFirstName"))
    middle_name = _strip_medical_credentials(clean_text(clinician_by_field, "ProviderMiddleName"))
    return prepare_clinician_name(last_name, first_name, middle_name or None)


def _office_address_tuple(office_by_field: dict[str, Any]) -> tuple[str, str, str, str, str]:
    return (
        clean_text(office_by_field, "Address1"),
        clean_text(office_by_field, "Address2"),
        clean_text(office_by_field, "City"),
        clean_text(office_by_field, "State").upper(),
        clean_text(office_by_field, "Zip")[:5],
    )


def compute_office_address_keys(offices_by_id: dict[str, dict[str, Any]]) -> dict[str, tuple[str | None, str | None]]:
    """Compute canonical address_key and premise_key UUID strings once per distinct office."""
    distinct_addrs = list(dict.fromkeys(_office_address_tuple(office_map) for office_map in offices_by_id.values()))
    if not distinct_addrs:
        return {}
    canonical_entries = address_fast.canonicalize_batch((*addr, "US") for addr in distinct_addrs)
    keys_by_addr = {
        addr: (canonical["address_key"], canonical["premise_key"])
        for addr, canonical in zip(distinct_addrs, canonical_entries, strict=True)
    }
    return {
        office_id: keys_by_addr[_office_address_tuple(office_map)] for office_id, office_map in offices_by_id.items()
    }


def _clean_phone10(raw_phone: str) -> str:
    digits = re.sub(r"\D", "", raw_phone or "")[-10:]
    if len(digits) != 10 or digits[:3] in _TOLL_FREE_PREFIXES:
        return ""
    return digits


def _cand_by_npi_map(candidates: Any) -> dict[str, dict[str, Any]]:
    return {cand["npi"]: cand for cand in candidates}


def _normalized_sex(clinician_by_field: dict[str, Any]) -> str:
    raw_sex = clean_text(clinician_by_field, "ProviderSex").upper()
    if raw_sex in {"M", "MALE"}:
        return "M"
    if raw_sex in {"F", "FEMALE"}:
        return "F"
    return ""


def _office_decision_key(office_id: str, clinician_by_field: dict[str, Any]) -> tuple[str, str, str, str, str]:
    return (
        office_id,
        clean_text(clinician_by_field, "ProviderLastName"),
        clean_text(clinician_by_field, "ProviderFirstName"),
        clean_text(clinician_by_field, "ProviderMiddleName"),
        _normalized_sex(clinician_by_field),
    )


def _match_office_pool(
    name: ClinicianName,
    sex_filter: str,
    office_cands: list[dict[str, Any]],
    prefix: str,
) -> tuple[str | None, str, dict[str, Any] | None]:
    selection = select_office_clinician(name, office_cands, sex=sex_filter)
    if selection.ambiguous:
        return None, "office_ambiguous", None
    if selection.candidate is None:
        return None, "unmatched", None
    npi = selection.candidate["npi"]
    if selection.rule == "exact":
        suffix = "address_key" if prefix == "tier_1a" else "premise_key"
    else:
        suffix = selection.rule or "office"
    return npi, f"{prefix}_{suffix}", selection.candidate


def _ak_candidates(
    office_id: str,
    keys_by_office: dict[str, tuple[str | None, str | None]],
    index_by_kind: dict[str, Any],
) -> list[dict[str, Any]]:
    addr_key, _ = keys_by_office[office_id]
    ak_cands = list(index_by_kind["cands_by_ak"].get(addr_key, ())) if addr_key else []
    if addr_key and (target_ak := index_by_kind["alias_by_ak"].get(addr_key)):
        ak_cands.extend(index_by_kind["cands_by_ak"].get(target_ak, ()))
    return ak_cands


def _match_state_tiers(
    office_by_field: dict[str, Any],
    name: ClinicianName,
    sex_filter: str,
    ref_by_kind: dict[str, Any],
) -> tuple[str | None, str, dict[str, Any] | None]:
    state_code = clean_text(office_by_field, "State").upper()
    exact_cands = [
        cand
        for cand in ref_by_kind["cands_by_state_last"].get((state_code, name.surname), ())
        if classify_clinician_name(name, cand, context="exact")
    ]
    cand_by_npi = _cand_by_npi_map(exact_cands)
    phone10 = _clean_phone10(clean_text(office_by_field, "ContactPhone"))
    if phone10:
        npi, is_ambig = select_unique_with_sex_tiebreak(
            exact_cands, lambda cand: phone10 in (cand.get("phones") or ()), sex_filter
        )
        if npi is not None:
            return npi, "tier_2a_phone", cand_by_npi[npi]
        if is_ambig:
            return None, "ambiguous", None

    zip5 = clean_text(office_by_field, "Zip")[:5]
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

    if zip5 and (toks := compound_lookup_tokens(name.surname_tokens, name.given_tokens)):
        tok_by_npi = _cand_by_npi_map(
            cand
            for tok in toks
            for cand in ref_by_kind["cands_by_state_tok"].get((state_code, tok), ())
            if zip5 in (cand.get("zips") or ()) and classify_clinician_name(name, cand, context="zip")
        )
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
    sex_filter = _normalized_sex(clinician_by_field)
    _, prem_key = keys_by_office[office_id]
    ak_cands = _ak_candidates(office_id, keys_by_office, ref_by_kind)
    npi, tier, cand = _match_office_pool(name, sex_filter, ak_cands, "tier_1a")
    if npi is not None or tier == "office_ambiguous":
        return npi, tier, cand

    pk_cands = list(ref_by_kind["cands_by_pk"].get(prem_key, ())) if prem_key else []
    npi, tier, cand = _match_office_pool(name, sex_filter, pk_cands, "tier_1b")
    if npi is not None or tier == "office_ambiguous":
        return npi, tier, cand

    return _match_state_tiers(office_by_field, name, sex_filter, ref_by_kind)


def _is_provider_id_group_compatible(names: list[ClinicianName], sexes: set[str]) -> bool:
    if len(sexes) > 1 or any(not name.surname or not name.given_tokens for name in names):
        return False
    if not is_surname_group_compatible(names):
        return False
    for left_name, right_name in combinations(names, 2):
        left_given, right_given = left_name.given_tokens, right_name.given_tokens
        is_compatible = is_given_sequence_compatible(
            left_given, right_given[:1], right_given[1:]
        ) or is_given_sequence_compatible(right_given, left_given[:1], left_given[1:])
        if not is_compatible:
            return False
    return True


def _propagate_provider_id_anchors(
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...],
    parsed_by_pair: dict[tuple[str, str], ClinicianName],
    provisional_by_pair: dict[tuple[str, str], tuple[str | None, str, dict[str, Any] | None]],
) -> None:
    pending_by_key: dict[tuple[str, str], list[tuple[str, str]]] = defaultdict(list)
    names_by_key: dict[tuple[str, str], list[ClinicianName]] = defaultdict(list)
    sexes_by_key: dict[tuple[str, str], set[str]] = defaultdict(set)
    anchors_by_key: dict[tuple[str, str], set[str]] = defaultdict(set)
    for office_id, provider_id, state_code, clinician_by_field in clinician_entries:
        pair = (office_id, provider_id)
        key = (state_code, provider_id)
        names_by_key[key].append(parsed_by_pair[pair])
        if sex_code := _normalized_sex(clinician_by_field):
            sexes_by_key[key].add(sex_code)
        npi, tier, _cand = provisional_by_pair[pair]
        if tier == "unmatched":
            pending_by_key[key].append(pair)
        elif npi and tier in _DIRECT_OFFICE_TIERS:
            anchors_by_key[key].add(npi)
    for key, pairs in pending_by_key.items():
        anchor_npis = anchors_by_key.get(key)
        if not anchor_npis or len(anchor_npis) != 1:
            continue
        if not _is_provider_id_group_compatible(names_by_key[key], sexes_by_key[key]):
            continue
        chosen_npi = next(iter(anchor_npis))
        for pair in pairs:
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
    pending_by_key: dict[tuple[str, str, str], dict[tuple[str, str], tuple[str, ...]]] = defaultdict(dict)
    for office_id, provider_id, state_code, _clinician in clinician_entries:
        pair = (office_id, provider_id)
        last_name, _, given_tokens = parsed_by_pair[pair]
        if (
            provisional_by_pair[pair][1] == "unmatched"
            and state_code
            and last_name
            and len(given_tokens) > 1
            and len(given_tokens[1]) > 1
        ):
            pending_by_key[state_code, last_name, given_tokens[0]][pair] = tuple(given_tokens[1:])
    if not pending_by_key:
        return
    anchors_by_key: dict[tuple[str, str, str], set[tuple[str, tuple[str, ...], bool]]] = defaultdict(set)
    for office_id, provider_id, state_code, _clinician in clinician_entries:
        pair = (office_id, provider_id)
        npi, tier, cand = provisional_by_pair[pair]
        last_name, _, given_tokens = parsed_by_pair[pair]
        if not npi or not given_tokens:
            continue
        key = (state_code, last_name, given_tokens[0])
        if key in pending_by_key:
            is_corroborated = tier in _DIRECT_OFFICE_TIERS and (
                cand is None or is_sibling_middle_compatible(given_tokens, cand)
            )
            anchors_by_key[key].add((npi, tuple(given_tokens[1:]), is_corroborated))
    for key, sibling_evidence in anchors_by_key.items():
        npis = {npi for npi, _, _ in sibling_evidence}
        if len(npis) != 1:
            continue
        middles = {middle for _, middle, trusted in sibling_evidence if trusted and middle}
        if not middles or not _has_compatible_anchor_middles(sibling_evidence):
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
    """Apply deterministic tiered medical Type 1 NPI resolution without guessing on ambiguity."""
    parsed_by_pair: dict[tuple[str, str], ClinicianName] = {}
    provisional_by_pair: dict[tuple[str, str], tuple[str | None, str, dict[str, Any] | None]] = {}
    for office_id, provider_id, _state_code, clinician_by_field in clinician_entries:
        pair = (office_id, provider_id)
        name = prepare_medical_clinician_name(clinician_by_field)
        parsed_by_pair[pair] = name
        provisional_by_pair[pair] = _match_clinician_entry(
            office_id, offices_by_id[office_id], clinician_by_field, name, keys_by_office, reference_index
        )

    _propagate_provider_id_anchors(clinician_entries, parsed_by_pair, provisional_by_pair)
    _propagate_sibling_offices(clinician_entries, parsed_by_pair, provisional_by_pair)

    surname_records_by_npi: dict[str, list[ClinicianName]] = defaultdict(list)
    for pair, (chosen_npi, _tier, _cand) in provisional_by_pair.items():
        if chosen_npi:
            surname_records_by_npi[chosen_npi].append(parsed_by_pair[pair])
    incompatible_npis = {npi for npi, names in surname_records_by_npi.items() if not is_surname_group_compatible(names)}

    final_resolutions: list[tuple[str, str, str | None, str]] = []
    for office_id, provider_id, _state_code, _clinician in clinician_entries:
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


async def _fetch_active_type1_by_npis(
    driver: Any,
    schema: str,
    npis: list[int],
    person_by_npi: dict[str, dict[str, Any]],
    cancel_check: Any,
) -> None:
    missing_npis = [npi for npi in npis if str(npi) not in person_by_npi]
    if not missing_npis:
        return
    npi_rel = storage_relation(schema, "npi")
    for batch in batched(missing_npis, _NPI_BATCH_SIZE):
        await cancel_check()
        fetched = await driver.fetch(
            f"SELECT {_NPI_PERSON_COLUMNS} FROM {npi_rel} n WHERE n.npi = ANY($1::bigint[]) AND {_ACTIVE_TYPE1_SQL}",
            list(batch),
        )
        for rec in fetched:
            person_by_npi[rec["npi"]] = dict(rec)


async def _fetch_unified_office_keys(
    driver: Any,
    schema: str,
    column: str,
    key_values: list[str],
    person_by_npi: dict[str, dict[str, Any]],
    target_by_key: dict[str, list[dict[str, Any]]],
    cancel_check: Any,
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
        await _fetch_active_type1_by_npis(driver, schema, batch_npis, person_by_npi, cancel_check)
        for rec in fetched:
            key_val, npi_val = rec["k"], rec["npi"]
            if not key_val or (key_val, npi_val) in seen_pairs:
                continue
            if (cand := person_by_npi.get(npi_val)) is not None:
                seen_pairs.add((key_val, npi_val))
                target_by_key[key_val].append(cand)


def _has_office_pool_decision(
    office_id: str,
    clinician_by_field: dict[str, Any],
    name: ClinicianName,
    cands: list[dict[str, Any]],
    prefix: str,
    index_by_kind: dict[str, Any],
) -> bool:
    decision = _match_office_pool(name, _normalized_sex(clinician_by_field), cands, prefix)
    if decision[1] == "unmatched":
        return False
    index_by_kind["office_decisions"][_office_decision_key(office_id, clinician_by_field)] = decision
    return True


async def _query_address_candidates(
    driver: Any,
    schema_opts: tuple[str, bool],
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...],
    keys_by_office: dict[str, tuple[str | None, str | None]],
    person_by_npi: dict[str, dict[str, Any]],
    index_by_kind: dict[str, Any],
    cancel_check: Any,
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
    await _fetch_unified_office_keys(
        driver, schema, "address_key", expanded_aks, person_by_npi, index_by_kind["cands_by_ak"], cancel_check
    )
    needed_pks: set[str] = set()
    for office_id, _pid, _st, clinician_by_field in clinician_entries:
        ak_cands = _ak_candidates(office_id, keys_by_office, index_by_kind)
        name = prepare_medical_clinician_name(clinician_by_field)
        if not _has_office_pool_decision(office_id, clinician_by_field, name, ak_cands, "tier_1a", index_by_kind):
            if prem_key := keys_by_office[office_id][1]:
                needed_pks.add(prem_key)
    await _fetch_unified_office_keys(
        driver, schema, "premise_key", sorted(needed_pks), person_by_npi, index_by_kind["cands_by_pk"], cancel_check
    )


def _has_tier1_decision(
    office_id: str,
    clinician_by_field: dict[str, Any],
    name: ClinicianName,
    keys_by_office: dict[str, tuple[str | None, str | None]],
    index_by_kind: dict[str, Any],
) -> bool:
    if _office_decision_key(office_id, clinician_by_field) in index_by_kind["office_decisions"]:
        return True
    _, prem_key = keys_by_office[office_id]
    pk_cands = list(index_by_kind["cands_by_pk"].get(prem_key, ())) if prem_key else []
    return _has_office_pool_decision(office_id, clinician_by_field, name, pk_cands, "tier_1b", index_by_kind)


def _unmatched_state_lookups(
    offices_by_id: dict[str, dict[str, Any]],
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...],
    keys_by_office: dict[str, tuple[str | None, str | None]],
    index_by_kind: dict[str, Any],
) -> tuple[dict[str, set[str]], dict[str, set[str]], set[str]]:
    surnames_by_state: dict[str, set[str]] = defaultdict(set)
    tokens_by_state: dict[str, set[str]] = defaultdict(set)
    needed_zips: set[str] = set()
    for office_id, _pid, state_code, clinician_by_field in clinician_entries:
        name = prepare_medical_clinician_name(clinician_by_field)
        if not state_code or not name.surname:
            continue
        if _has_tier1_decision(office_id, clinician_by_field, name, keys_by_office, index_by_kind):
            continue
        surnames_by_state[state_code].add(name.surname)
        if zip5 := clean_text(offices_by_id[office_id], "Zip")[:5]:
            needed_zips.add(zip5)
            tokens_by_state[state_code].update(compound_lookup_tokens(name.surname_tokens, name.given_tokens))
    return surnames_by_state, tokens_by_state, needed_zips


def _merge_state_candidate(
    rec_by_field: dict[str, Any],
    merged_by_state_npi: dict[tuple[str, str], dict[str, Any]],
) -> None:
    key = (rec_by_field["st"], rec_by_field["npi"])
    zips = set(rec_by_field.get("zips") or ())
    phones = set(rec_by_field.get("phones") or ())
    existing = merged_by_state_npi.get(key)
    if existing is None:
        merged_by_state_npi[key] = {**rec_by_field, "zips": zips, "phones": phones}
        return
    existing["zips"].update(zips)
    existing["phones"].update(phones)


def _index_merged_state_candidates(
    merged_by_state_npi: dict[tuple[str, str], dict[str, Any]],
    surnames_by_state: dict[str, set[str]],
    tokens_by_state: dict[str, set[str]],
    index_by_kind: dict[str, Any],
) -> None:
    empty_terms: set[str] = set()
    for (state_code, _npi_val), candidate_map in sorted(merged_by_state_npi.items()):
        state_surnames = surnames_by_state.get(state_code, empty_terms)
        if state_surnames:
            cand_surnames = {
                "".join(clean_surname_tokens(candidate_map.get(col_name)))
                for col_name in ("provider_last_name", "provider_other_last_name")
            }
            for surname in sorted(cand_surnames & state_surnames):
                if surname:
                    index_by_kind["cands_by_state_last"][state_code, surname].append(candidate_map)
        state_tokens = tokens_by_state.get(state_code, empty_terms)
        if not state_tokens:
            continue
        cand_toks: set[str] = set()
        for last_col, mid_col in (
            ("provider_last_name", "provider_middle_name"),
            ("provider_other_last_name", "provider_other_middle_name"),
        ):
            cand_toks.update(meaningful_surname_tokens(clean_surname_tokens(candidate_map.get(last_col))))
            cand_toks.update(tok for tok in clean_name_tokens(candidate_map.get(mid_col)) if len(tok) >= 3)
        for tok in sorted(cand_toks & state_tokens):
            index_by_kind["cands_by_state_tok"][state_code, tok].append(candidate_map)


async def _query_state_medical_candidates(
    driver: Any,
    schema: str,
    offices_by_id: dict[str, dict[str, Any]],
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...],
    keys_by_office: dict[str, tuple[str | None, str | None]],
    index_by_kind: dict[str, Any],
    cancel_check: Any,
) -> None:
    surnames_by_state, tokens_by_state, needed_zips = _unmatched_state_lookups(
        offices_by_id, clinician_entries, keys_by_office, index_by_kind
    )
    if not surnames_by_state and not needed_zips:
        return
    npi_rel = storage_relation(schema, "npi")
    unified_rel = storage_relation(schema, "entity_address_unified")
    merged_by_state_npi: dict[tuple[str, str], dict[str, Any]] = {}
    loc_agg_cols = (
        f"{_NPI_PERSON_COLUMNS}, upper(btrim(u.state_code)) AS st, "
        f"array_agg(DISTINCT u.zip5) FILTER (WHERE u.zip5 IS NOT NULL) AS zips, "
        f"array_agg(DISTINCT right(regexp_replace(coalesce(u.phone_number, ''), '\\D', '', 'g'), 10)) "
        f"FILTER (WHERE length(regexp_replace(coalesce(u.phone_number, ''), '\\D', '', 'g')) >= 10) AS phones "
    )
    group_by = (
        "GROUP BY n.npi, n.provider_last_name, n.provider_first_name, n.provider_middle_name, "
        "n.provider_other_last_name, n.provider_other_first_name, n.provider_other_middle_name, "
        "n.provider_sex_code, upper(btrim(u.state_code))"
    )
    surname_sql = (
        f"SELECT {loc_agg_cols} FROM {npi_rel} n JOIN {unified_rel} u ON u.npi = n.npi "
        f"WHERE {_ACTIVE_TYPE1_SQL} AND upper(btrim(u.state_code)) = $1 "
        f"AND (regexp_replace(normalize(upper(coalesce(n.provider_last_name, '')), NFC), "
        f"'[[:space:][:punct:][:cntrl:]]+', '', 'g') = ANY($2::text[]) "
        f"OR regexp_replace(normalize(upper(coalesce(n.provider_other_last_name, '')), NFC), "
        f"'[[:space:][:punct:][:cntrl:]]+', '', 'g') = ANY($2::text[])) "
        f"{group_by}"
    )
    for state_code in sorted(surnames_by_state):
        for batch in batched(sorted(surnames_by_state[state_code]), _STATE_SURNAME_BATCH_SIZE):
            await cancel_check()
            for fetched_rec in await driver.fetch(surname_sql, state_code, list(batch)):
                _merge_state_candidate(dict(fetched_rec), merged_by_state_npi)
    if needed_zips and tokens_by_state:
        zip_sql = (
            f"SELECT {loc_agg_cols} FROM {unified_rel} u JOIN {npi_rel} n ON n.npi = u.npi "
            f"WHERE u.zip5 = ANY($1::varchar[]) AND u.state_code IS NOT NULL AND {_ACTIVE_TYPE1_SQL} "
            f"{group_by}"
        )
        for zip_batch in batched(sorted(needed_zips), _ZIP_BATCH_SIZE):
            await cancel_check()
            for fetched_rec in await driver.fetch(zip_sql, list(zip_batch)):
                _merge_state_candidate(dict(fetched_rec), merged_by_state_npi)
    _index_merged_state_candidates(merged_by_state_npi, surnames_by_state, tokens_by_state, index_by_kind)


async def load_reference_index_from_db(
    directory: Any,
    offices_by_id: dict[str, dict[str, Any]],
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...],
    keys_by_office: dict[str, tuple[str | None, str | None]],
    cancel_check: Any,
) -> dict[str, Any]:
    """Query entity_address_unified, address_alias_v1, and active Type 1 npi in bounded read-only batches."""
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
        person_by_npi: dict[str, dict[str, Any]] = {}
        await _query_address_candidates(
            driver, (schema, has_alias), clinician_entries, keys_by_office, person_by_npi, index_by_kind, cancel_check
        )
        await _query_state_medical_candidates(
            driver, schema, offices_by_id, clinician_entries, keys_by_office, index_by_kind, cancel_check
        )
    return index_by_kind
