# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Deterministic set-based vision clinician NPI resolution via canonical office address keys."""

import re
from collections import defaultdict
from itertools import batched, zip_longest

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
from process.superior_vision_directory_store import clean_text

_VISION_TAXONOMY_PREFIXES = ("152W", "207W", "156F")
_VISION_EXACT_TAXONOMIES = frozenset({"332H00000X"})
_SUPPLEMENTAL_OFFICE_TAXONOMIES = (
    "390200000X",  # Student in an Organized Health Care Education/Training Program
    "207Q00000X",  # Family Medicine
    "207R00000X",  # Internal Medicine
    "208000000X",  # Pediatrics
    "208600000X",  # Surgery
    "208200000X",  # Plastic Surgery
)
_TOLL_FREE_PREFIXES = frozenset({"800", "888", "877", "866", "855", "844", "833"})
_ADDRESS_BATCH_SIZE = 2000
_NPI_BATCH_SIZE = 2000
_VISION_CREDENTIAL_SUFFIX_RE = re.compile(r"(?:,?\s*\b(?:O\.?D\.?|M\.?D\.?|D\.?O\.?|F\.?A\.?A\.?O\.?)\b\.?)+$", re.I)
_ACTIVE_TYPE1_VISION_SQL = (
    "n.entity_type_code = 1 "
    "AND (n.npi_deactivation_date IS NULL OR "
    "(n.npi_reactivation_date IS NOT NULL AND n.npi_reactivation_date >= n.npi_deactivation_date)) "
    "AND (EXISTS (SELECT 1 FROM unnest(n.search_taxonomy_codes) tc "
    "WHERE tc LIKE '152W%' OR tc LIKE '207W%' OR tc LIKE '156F%' OR tc = '332H00000X') "
    "OR regexp_replace(upper(coalesce(n.provider_credential_text, '')), '\\.', '', 'g') "
    "~ '(^|[^A-Z0-9])OD($|[^A-Z0-9])')"
)
_ACTIVE_TYPE1_SUPPLEMENTAL_SQL = (
    "n.entity_type_code = 1 "
    "AND (n.npi_deactivation_date IS NULL OR "
    "(n.npi_reactivation_date IS NOT NULL AND n.npi_reactivation_date >= n.npi_deactivation_date)) "
    "AND n.search_taxonomy_codes && $1::varchar[]"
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


def _strip_vision_credentials(raw_part):
    cleaned = _VISION_CREDENTIAL_SUFFIX_RE.sub("", str(raw_part or "").strip()).strip(" ,")
    return cleaned


def prepare_superior_clinician_name(clinician_by_field):
    """Prepare normalized surname and given tokens from separate Superior Vision name fields."""
    last_name = _strip_vision_credentials(clean_text(clinician_by_field, "ProviderLastName"))
    first_name = _strip_vision_credentials(clean_text(clinician_by_field, "ProviderFirstName"))
    return prepare_clinician_name(last_name, first_name)


def _office_address_tuple(office_by_field):
    return (
        clean_text(office_by_field, "Address1"),
        clean_text(office_by_field, "Address2"),
        clean_text(office_by_field, "City"),
        clean_text(office_by_field, "State").upper(),
        clean_text(office_by_field, "Zip")[:5],
    )


def compute_office_address_keys(offices_by_id):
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


def _clean_phone10(raw_phone):
    digits = re.sub(r"\D", "", raw_phone or "")[-10:]
    if len(digits) != 10 or digits[:3] in _TOLL_FREE_PREFIXES:
        return ""
    return digits


def _cand_map(candidates):
    return {cand["npi"]: cand for cand in candidates}


def _match_office_pool(name, sex, vision_cands, supp_cands, prefix):
    selection = select_office_clinician(name, vision_cands, sex=sex, exact_only=supp_cands)
    if selection.ambiguous:
        return None, "office_ambiguous", None
    if selection.candidate is None:
        return None, "unmatched", None
    npi = selection.candidate["npi"]
    if any(cand["npi"] == npi for cand in supp_cands):
        suffix = "supplemental_office"
    elif selection.rule == "exact":
        suffix = "address_key" if prefix == "tier_1a" else "premise_key"
    else:
        suffix = selection.rule
    return npi, f"{prefix}_{suffix}", selection.candidate


def _office_decision_key(office_id, clinician_by_field):
    return (
        office_id,
        clean_text(clinician_by_field, "ProviderLastName"),
        clean_text(clinician_by_field, "ProviderFirstName"),
        clean_text(clinician_by_field, "ProviderSex").upper(),
    )


def _ak_pools(office_id, keys_by_office, index_by_kind):
    addr_key, _ = keys_by_office[office_id]
    ak_cands = list(index_by_kind["cands_by_ak"].get(addr_key, ())) if addr_key else []
    supp_ak = list(index_by_kind["supp_by_ak"].get(addr_key, ())) if addr_key else []
    if addr_key and (target_ak := index_by_kind["alias_by_ak"].get(addr_key)):
        ak_cands.extend(index_by_kind["cands_by_ak"].get(target_ak, ()))
        supp_ak.extend(index_by_kind["supp_by_ak"].get(target_ak, ()))
    return ak_cands, supp_ak


def _match_state_tiers(office_by_field, name, sex, ref_by_kind):
    state = clean_text(office_by_field, "State").upper()
    exact_cands = [
        cand
        for cand in ref_by_kind["cands_by_state_last"].get((state, name.surname), ())
        if classify_clinician_name(name, cand, context="exact")
    ]
    cand_by_npi = _cand_map(exact_cands)
    phone10 = _clean_phone10(clean_text(office_by_field, "ContactPhone"))
    if phone10:
        npi, is_ambig = select_unique_with_sex_tiebreak(
            exact_cands, lambda cand: phone10 in (cand.get("phones") or ()), sex
        )
        if npi is not None:
            return npi, "tier_2a_phone", cand_by_npi[npi]
        if is_ambig:
            return None, "ambiguous", None

    zip5 = clean_text(office_by_field, "Zip")[:5]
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
        tok_by_npi = _cand_map(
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


def _match_clinician_entry(office_id, office_by_field, clinician_by_field, name, keys_by_office, ref_by_kind):
    decision_key = _office_decision_key(office_id, clinician_by_field)
    if decision := ref_by_kind["office_decisions"].get(decision_key):
        return decision
    sex = clean_text(clinician_by_field, "ProviderSex").upper()
    sex_filter = sex if sex in {"M", "F"} else ""
    _, prem_key = keys_by_office[office_id]
    ak_cands, supp_ak = _ak_pools(office_id, keys_by_office, ref_by_kind)
    npi, tier, cand = _match_office_pool(name, sex_filter, ak_cands, supp_ak, "tier_1a")
    if npi is not None or tier == "office_ambiguous":
        return npi, tier, cand

    pk_cands = ref_by_kind["cands_by_pk"].get(prem_key, ()) if prem_key else ()
    supp_pk = ref_by_kind["supp_by_pk"].get(prem_key, ()) if prem_key else ()
    npi, tier, cand = _match_office_pool(name, sex_filter, pk_cands, supp_pk, "tier_1b")
    if npi is not None or tier == "office_ambiguous":
        return npi, tier, cand

    return _match_state_tiers(office_by_field, name, sex_filter, ref_by_kind)


def _propagate_provider_id_anchors(clinician_entries, parsed_by_pair, provisional_by_pair):
    """Propagate a unique direct Tier-1 NPI across offices sharing the same (state, ProviderId)."""
    pending_by_key = defaultdict(list)
    names_by_key = defaultdict(list)
    anchors_by_key = defaultdict(set)
    for office_id, provider_id, state, _clinician in clinician_entries:
        pair = (office_id, provider_id)
        key = (state, provider_id)
        name = parsed_by_pair[pair]
        names_by_key[key].append(name)
        npi, tier, _cand = provisional_by_pair[pair]
        if tier == "unmatched":
            pending_by_key[key].append(pair)
        elif npi and tier in _DIRECT_OFFICE_TIERS:
            anchors_by_key[key].add(npi)
    for key, pairs in pending_by_key.items():
        anchor_npis = anchors_by_key.get(key)
        if not anchor_npis or len(anchor_npis) != 1:
            continue
        if not is_surname_group_compatible(names_by_key[key]):
            continue
        chosen_npi = next(iter(anchor_npis))
        for pair in pairs:
            provisional_by_pair[pair] = (chosen_npi, "tier_4_provider_id", None)


def _has_compatible_anchor_middles(sibling_evidence):
    middles = (middle for _, middle, _ in sibling_evidence if middle)
    for position in zip_longest(*middles, fillvalue=""):
        tokens = {token for token in position if token}
        if len({token[0] for token in tokens}) > 1 or sum(len(token) > 1 for token in tokens) > 1:
            return False
    return True


def _propagate_sibling_offices(clinician_entries, parsed_by_pair, provisional_by_pair):
    pending = defaultdict(dict)
    for office_id, provider_id, state, _clinician in clinician_entries:
        pair = (office_id, provider_id)
        last, _, given = parsed_by_pair[pair]
        if provisional_by_pair[pair][1] == "unmatched" and state and last and len(given) > 1 and len(given[1]) > 1:
            pending[state, last, given[0]][pair] = tuple(given[1:])
    if not pending:
        return
    anchors = defaultdict(set)
    for office_id, provider_id, state, _clinician in clinician_entries:
        pair = (office_id, provider_id)
        npi, tier, cand = provisional_by_pair[pair]
        last, _, given = parsed_by_pair[pair]
        if not npi or not given:
            continue
        key = (state, last, given[0])
        if key in pending:
            is_corroborated = tier in _DIRECT_OFFICE_TIERS and (
                cand is None or is_sibling_middle_compatible(given, cand)
            )
            anchors[key].add((npi, tuple(given[1:]), is_corroborated))
    for key, sibling_evidence in anchors.items():
        npis = {npi for npi, _, _ in sibling_evidence}
        if len(npis) != 1:
            continue
        middles = {middle for _, middle, trusted in sibling_evidence if trusted and middle}
        if not middles or not _has_compatible_anchor_middles(sibling_evidence):
            continue
        chosen_npi = next(iter(npis))
        for pair, middle in pending[key].items():
            if middle in middles:
                provisional_by_pair[pair] = (chosen_npi, "tier_4_sibling_office", None)


def resolve_clinicians_from_reference_index(offices_by_id, clinician_entries, keys_by_office, reference_index):
    """Apply deterministic tiered vision NPI resolution without guessing across ambiguous candidates."""
    parsed_by_pair = {}
    provisional_by_pair = {}
    for office_id, provider_id, _state, clinician_by_field in clinician_entries:
        pair = (office_id, provider_id)
        name = prepare_superior_clinician_name(clinician_by_field)
        parsed_by_pair[pair] = name
        office_by_field = offices_by_id[office_id]
        provisional_by_pair[pair] = _match_clinician_entry(
            office_id, office_by_field, clinician_by_field, name, keys_by_office, reference_index
        )

    _propagate_provider_id_anchors(clinician_entries, parsed_by_pair, provisional_by_pair)
    _propagate_sibling_offices(clinician_entries, parsed_by_pair, provisional_by_pair)

    surname_records_by_npi = defaultdict(list)
    for pair, (chosen_npi, _tier, _cand) in provisional_by_pair.items():
        if chosen_npi:
            surname_records_by_npi[chosen_npi].append(parsed_by_pair[pair])
    incompatible_npis = {npi for npi, names in surname_records_by_npi.items() if not is_surname_group_compatible(names)}

    final_resolutions = []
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


def empty_reference_index():
    """Construct an empty reference index when database tables are absent in unit tests."""
    return {
        "office_decisions": {},
        "alias_by_ak": {},
        "cands_by_ak": defaultdict(list),
        "cands_by_pk": defaultdict(list),
        "supp_by_ak": defaultdict(list),
        "supp_by_pk": defaultdict(list),
        "cands_by_state_last": defaultdict(list),
        "cands_by_state_tok": defaultdict(list),
    }


async def load_reference_index_from_db(directory, offices_by_id, clinician_entries, keys_by_office, cancel_check):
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
        vision_by_npi = await _load_active_vision_clinicians(driver, schema, cancel_check)
        await _query_address_candidates(
            driver,
            (schema, has_alias),
            clinician_entries,
            keys_by_office,
            vision_by_npi,
            index_by_kind,
            cancel_check,
        )
        await _query_state_vision_candidates(
            driver,
            schema,
            offices_by_id,
            clinician_entries,
            keys_by_office,
            vision_by_npi,
            index_by_kind,
            cancel_check,
        )
    return index_by_kind


async def _load_active_vision_clinicians(driver, schema, cancel_check):
    npi_rel = storage_relation(schema, "npi")
    await cancel_check()
    fetched = await driver.fetch(f"SELECT {_NPI_PERSON_COLUMNS} FROM {npi_rel} n WHERE {_ACTIVE_TYPE1_VISION_SQL}")
    return {rec["npi"]: dict(rec) for rec in fetched}


async def _load_supplemental_office_clinicians(driver, schema, office_npis, cancel_check):
    npi_rel = storage_relation(schema, "npi")
    clinicians_by_npi = {}
    for batch in batched(office_npis, _NPI_BATCH_SIZE):
        await cancel_check()
        fetched = await driver.fetch(
            f"SELECT {_NPI_PERSON_COLUMNS} FROM {npi_rel} n "
            f"WHERE n.npi = ANY($2::bigint[]) AND {_ACTIVE_TYPE1_SUPPLEMENTAL_SQL}",
            list(_SUPPLEMENTAL_OFFICE_TAXONOMIES),
            list(batch),
        )
        clinicians_by_npi.update((rec["npi"], dict(rec)) for rec in fetched)
    return clinicians_by_npi


def _has_office_pool_decision(office_id, clinician_by_field, name, pools, prefix, index_by_kind):
    sex = clean_text(clinician_by_field, "ProviderSex").upper()
    sex_filter = sex if sex in {"M", "F"} else ""
    decision = _match_office_pool(name, sex_filter, *pools, prefix)
    if decision[1] == "unmatched":
        return False
    index_by_kind["office_decisions"][_office_decision_key(office_id, clinician_by_field)] = decision
    return True


async def _query_address_candidates(
    driver, schema_opts, clinician_entries, keys_by_office, vision_by_npi, index_by_kind, cancel_check
):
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
    await _fetch_unified_keys(
        driver,
        schema,
        "address_key",
        expanded_aks,
        vision_by_npi,
        (index_by_kind["cands_by_ak"], index_by_kind["supp_by_ak"]),
        cancel_check,
    )
    needed_pks = set()
    for office_id, _pid, _st, clinician_by_field in clinician_entries:
        pools = _ak_pools(office_id, keys_by_office, index_by_kind)
        name = prepare_superior_clinician_name(clinician_by_field)
        if not _has_office_pool_decision(office_id, clinician_by_field, name, pools, "tier_1a", index_by_kind):
            if pk := keys_by_office[office_id][1]:
                needed_pks.add(pk)
    await _fetch_unified_keys(
        driver,
        schema,
        "premise_key",
        sorted(needed_pks),
        vision_by_npi,
        (index_by_kind["cands_by_pk"], index_by_kind["supp_by_pk"]),
        cancel_check,
    )


async def _fetch_unified_keys(driver, schema, column, key_values, vision_by_npi, target_maps, cancel_check):
    if not key_values:
        return
    vision_targets, supp_targets = target_maps
    unified_rel = storage_relation(schema, "entity_address_unified")
    col_ident = storage_identifier(column)
    seen_pairs = set()
    sql = (
        f"SELECT DISTINCT u.{col_ident}::text AS k, u.npi::text AS npi "
        f"FROM {unified_rel} u "
        f"WHERE u.{col_ident} = ANY($1::uuid[]) AND u.npi IS NOT NULL"
    )
    for batch in batched(key_values, _ADDRESS_BATCH_SIZE):
        await cancel_check()
        fetched = await driver.fetch(sql, list(batch))
        unknown_npis = {int(rec["npi"]) for rec in fetched if rec["k"] and rec["npi"] not in vision_by_npi}
        supp_by_npi = await _load_supplemental_office_clinicians(driver, schema, sorted(unknown_npis), cancel_check)
        for rec in fetched:
            key_val, npi_val = rec["k"], rec["npi"]
            if not key_val or (key_val, npi_val) in seen_pairs:
                continue
            if (cand := vision_by_npi.get(npi_val)) is not None:
                seen_pairs.add((key_val, npi_val))
                vision_targets[key_val].append(cand)
            elif (cand := supp_by_npi.get(npi_val)) is not None:
                seen_pairs.add((key_val, npi_val))
                supp_targets[key_val].append(cand)


def _has_tier1_decision(office_id, clinician_by_field, name, keys_by_office, index_by_kind):
    if _office_decision_key(office_id, clinician_by_field) in index_by_kind["office_decisions"]:
        return True
    _, prem_key = keys_by_office[office_id]
    pk_cands = index_by_kind["cands_by_pk"].get(prem_key, ()) if prem_key else ()
    supp_pk = index_by_kind["supp_by_pk"].get(prem_key, ()) if prem_key else ()
    return _has_office_pool_decision(office_id, clinician_by_field, name, (pk_cands, supp_pk), "tier_1b", index_by_kind)


def _surnames_and_tokens_needed(offices_by_id, clinician_entries, keys_by_office, index_by_kind):
    surnames_by_state = defaultdict(set)
    tokens_by_state = defaultdict(set)
    for office_id, _pid, state, clinician_by_field in clinician_entries:
        name = prepare_superior_clinician_name(clinician_by_field)
        if not state or not name.surname:
            continue
        if _has_tier1_decision(office_id, clinician_by_field, name, keys_by_office, index_by_kind):
            continue
        surnames_by_state[state].add(name.surname)
        if clean_text(offices_by_id[office_id], "Zip")[:5]:
            tokens_by_state[state].update(compound_lookup_tokens(name.surname_tokens, name.given_tokens))
    return surnames_by_state, tokens_by_state


def _matching_vision_clinicians(vision_by_npi, wanted_surnames, wanted_tokens):
    clinicians_by_npi = {}
    for npi, cand_by_field in vision_by_npi.items():
        surnames = sorted(
            {
                surname
                for lk in ("provider_last_name", "provider_other_last_name")
                if (surname := "".join(clean_surname_tokens(cand_by_field.get(lk)))) in wanted_surnames
            }
        )
        cand_toks = set()
        if wanted_tokens:
            for lk, mk in (
                ("provider_last_name", "provider_middle_name"),
                ("provider_other_last_name", "provider_other_middle_name"),
            ):
                cand_toks.update(meaningful_surname_tokens(clean_surname_tokens(cand_by_field.get(lk))))
                cand_toks.update(tok for tok in clean_name_tokens(cand_by_field.get(mk)) if len(tok) >= 3)
            cand_toks &= wanted_tokens
        if surnames or cand_toks:
            clinicians_by_npi[npi] = (cand_by_field, surnames, sorted(cand_toks))
    return clinicians_by_npi


def _index_state_location(loc_rec, surnames_by_state, tokens_by_state, clinicians_by_npi, index_by_kind):
    state = loc_rec["st"]
    state_surnames = surnames_by_state.get(state, ())
    state_tokens = tokens_by_state.get(state, ())
    base_cand, cand_surnames, cand_toks = clinicians_by_npi[loc_rec["npi"]]
    enriched_by_field = {**base_cand, "zips": loc_rec["zips"], "phones": loc_rec["phones"]}
    for surname in cand_surnames:
        if surname in state_surnames:
            index_by_kind["cands_by_state_last"][state, surname].append(enriched_by_field)
    for tok in cand_toks:
        if tok in state_tokens:
            index_by_kind["cands_by_state_tok"][state, tok].append(enriched_by_field)


async def _query_state_vision_candidates(
    driver, schema, offices_by_id, clinician_entries, keys_by_office, vision_by_npi, index_by_kind, cancel_check
):
    surnames_by_state, tokens_by_state = _surnames_and_tokens_needed(
        offices_by_id, clinician_entries, keys_by_office, index_by_kind
    )
    if not surnames_by_state and not tokens_by_state:
        return
    wanted_surnames = set().union(*surnames_by_state.values()) if surnames_by_state else set()
    wanted_tokens = set().union(*tokens_by_state.values()) if tokens_by_state else set()
    clinicians_by_npi = _matching_vision_clinicians(vision_by_npi, wanted_surnames, wanted_tokens)
    if not clinicians_by_npi:
        return
    unified_rel = storage_relation(schema, "entity_address_unified")
    loc_sql = (
        f"SELECT u.npi::text AS npi, upper(btrim(u.state_code)) AS st, "
        f"array_agg(DISTINCT u.zip5) FILTER (WHERE u.zip5 IS NOT NULL) AS zips, "
        f"array_agg(DISTINCT right(regexp_replace(coalesce(u.phone_number, ''), '\\D', '', 'g'), 10)) "
        f"FILTER (WHERE length(regexp_replace(coalesce(u.phone_number, ''), '\\D', '', 'g')) >= 10) AS phones "
        f"FROM {unified_rel} u "
        f"WHERE u.npi = ANY($1::bigint[]) AND u.state_code IS NOT NULL "
        f"GROUP BY u.npi, upper(btrim(u.state_code))"
    )
    for batch in batched(sorted(int(npi) for npi in clinicians_by_npi), _NPI_BATCH_SIZE):
        await cancel_check()
        for loc_rec in await driver.fetch(loc_sql, list(batch)):
            _index_state_location(loc_rec, surnames_by_state, tokens_by_state, clinicians_by_npi, index_by_kind)
