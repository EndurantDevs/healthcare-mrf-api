# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Deterministic set-based NPI resolution for Ameritas dental rows via canonical address keys."""

import re
from collections import defaultdict
from itertools import batched

from db.plan_release_storage import storage_identifier, storage_relation
from process.ameritas_directory_normalization import clean_field_text, require_digits_id
from process.ext.address_canon import address_key_v1, key_from_identity, premise_identity_key_v1
from process.provider_directory_generic_source_policy import (
    _FACTORY,
    _PUBLISHER,
    source_readonly_transaction,
)
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.provider_directory_projection_stage import _copy_driver

_STRIP_TITLES = frozenset(
    {"DDS", "DMD", "MD", "DO", "MS", "MSD", "PHD", "PC", "PLLC", "INC", "LLC", "JR", "SR", "II", "III", "IV", "V"}
)
_DENTAL_TAXONOMY_PREFIXES = ("122", "124Q", "126")
_DENTAL_EXACT_TAXONOMIES = frozenset({"204E00000X"})
_TOLL_FREE_PREFIXES = frozenset({"800", "888", "877", "866", "855", "844", "833"})
_ADDRESS_BATCH_SIZE = 2000
_NPI_BATCH_SIZE = 2000
_ACTIVE_TYPE1_DENTAL_SQL = (
    "n.entity_type_code = 1 "
    "AND (n.npi_deactivation_date IS NULL OR "
    "(n.npi_reactivation_date IS NOT NULL AND n.npi_reactivation_date >= n.npi_deactivation_date)) "
    "AND (EXISTS (SELECT 1 FROM unnest(n.search_taxonomy_codes) tc "
    "WHERE tc LIKE '122%' OR tc LIKE '124Q%' OR tc LIKE '126%' OR tc = '204E00000X') "
    "OR regexp_replace(upper(coalesce(n.provider_credential_text, '')), '\\.', '', 'g') "
    "~ '(^|[^A-Z0-9])(DDS|DMD)($|[^A-Z0-9])')"
)


def clean_name_tokens(raw_text):
    """Normalize uppercase alphanumeric name tokens with professional credentials stripped."""
    if not raw_text:
        return []
    normalized = re.sub(r"[^A-Z0-9\s]", " ", str(raw_text).upper())
    return [tok for tok in normalized.split() if tok and tok not in _STRIP_TITLES]


def parse_clinician_name(raw_name):
    """Extract joined surname and given-name tokens from 'Last, First Middle'."""
    if "," in raw_name:
        last_part, given_part = raw_name.split(",", 1)
    else:
        tokens = raw_name.split()
        last_part, given_part = (tokens[-1], " ".join(tokens[:-1])) if len(tokens) > 1 else (raw_name, "")
    last_joined = "".join(clean_name_tokens(last_part))
    given_tokens = clean_name_tokens(given_part)
    return last_joined, given_tokens


def _is_given_sequence_compatible(ameritas_given, npi_first_tokens, npi_mid_tokens):
    if not ameritas_given or not npi_first_tokens:
        return False
    npi_full = npi_first_tokens + npi_mid_tokens
    if ameritas_given[0] != npi_full[0]:
        if "".join(ameritas_given[:2]) != "".join(npi_first_tokens):
            return False
        rem_am = ameritas_given[2:]
        rem_npi = npi_mid_tokens
    else:
        rem_am = ameritas_given[1:]
        rem_npi = npi_full[1:]
    for am_tok, npi_tok in zip(rem_am, rem_npi, strict=False):
        if len(am_tok) == 1 or len(npi_tok) == 1:
            if am_tok[0] != npi_tok[0]:
                return False
        elif am_tok != npi_tok:
            return False
    return True


def is_exact_clinician_match(am_last, am_given, candidate_by_field, am_sex):
    """Require exact surname, compatible full given/middle tokens, and non-conflicting sex."""
    cand_sex = (candidate_by_field.get("sex") or "").strip().upper()
    if am_sex in {"M", "F"} and cand_sex in {"M", "F"} and am_sex != cand_sex:
        return False
    for last_key, first_key, mid_key in (("l1", "f1", "m1"), ("l2", "f2", "m2")):
        cand_last = "".join(clean_name_tokens(candidate_by_field.get(last_key)))
        if not am_last or cand_last != am_last:
            continue
        first_tokens = clean_name_tokens(candidate_by_field.get(first_key))
        mid_tokens = clean_name_tokens(candidate_by_field.get(mid_key))
        if _is_given_sequence_compatible(am_given, first_tokens, mid_tokens):
            return True
    return False


def _is_dental_candidate(candidate_by_field):
    taxonomies = candidate_by_field.get("tax") or ()
    for code in taxonomies:
        code_str = str(code)
        if code_str.startswith(_DENTAL_TAXONOMY_PREFIXES) or code_str in _DENTAL_EXACT_TAXONOMIES:
            return True
    cred_normalized = re.sub(r"\.", "", str(candidate_by_field.get("cred") or "").upper())
    cred_tokens = set(re.findall(r"[A-Z0-9]+", cred_normalized))
    return bool(cred_tokens & {"DDS", "DMD"})


def _office_key_tuple(entry_by_field):
    return (
        clean_field_text(entry_by_field, "stdAddress"),
        clean_field_text(entry_by_field, "stdAddress2"),
        clean_field_text(entry_by_field, "stdCity"),
        clean_field_text(entry_by_field, "stdState").upper(),
        clean_field_text(entry_by_field, "stdZip")[:5],
    )


def compute_office_address_keys(provider_entries):
    """Compute canonical address_key and premise_key UUID strings once per distinct office."""
    keys_by_office = {}
    for entry_by_field in provider_entries:
        office = _office_key_tuple(entry_by_field)
        if office not in keys_by_office:
            line1, line2, city, state, zip5 = office
            addr_uuid = address_key_v1(line1, line2, city, state, zip5, "US")
            prem_ident = premise_identity_key_v1(line1, line2, city, state, zip5, "US")
            prem_uuid = key_from_identity(prem_ident) if prem_ident else None
            keys_by_office[office] = (str(addr_uuid) if addr_uuid else None, str(prem_uuid) if prem_uuid else None)
    return keys_by_office


def _clean_phone10(raw_phone):
    digits = re.sub(r"\D", "", raw_phone or "")[-10:]
    if len(digits) != 10 or digits[:3] in _TOLL_FREE_PREFIXES:
        return ""
    return digits


def _is_publisher_npi_acceptable(raw_npi, raw_name, publisher_meta_by_npi):
    if not is_valid_npi(raw_npi):
        return False
    meta = publisher_meta_by_npi.get(raw_npi)
    if meta is None:
        return True
    entity_type_code, name_token_set = meta
    if entity_type_code != 1:
        return False
    row_tokens = set(clean_name_tokens(raw_name))
    return bool(row_tokens & name_token_set)


def resolve_rows_from_reference_index(provider_entries, keys_by_office, reference_index):
    """Apply the calibrated deterministic cascade without guessing across ambiguous candidates."""
    publisher_meta_by_npi = reference_index["publisher_meta_by_npi"]
    alias_by_ak = reference_index["alias_by_ak"]
    cands_by_ak = reference_index["cands_by_ak"]
    cands_by_pk = reference_index["cands_by_pk"]
    cands_by_state_last = reference_index["cands_by_state_last"]

    provisional_by_ain = {}
    surnames_by_npi = defaultdict(set)
    for entry_by_field in provider_entries:
        ain = require_digits_id(entry_by_field, "ain")
        raw_name = clean_field_text(entry_by_field, "name")
        am_last, am_given = parse_clinician_name(raw_name)
        raw_npi = clean_field_text(entry_by_field, "npi")
        if _is_publisher_npi_acceptable(raw_npi, raw_name, publisher_meta_by_npi):
            provisional_by_ain[ain] = (raw_npi, "tier_0_publisher_npi")
            if am_last:
                surnames_by_npi[raw_npi].add(am_last)
            continue
        tier_pair = _match_non_publisher_row(
            entry_by_field,
            am_last,
            am_given,
            keys_by_office,
            alias_by_ak,
            cands_by_ak,
            cands_by_pk,
            cands_by_state_last,
        )
        provisional_by_ain[ain] = tier_pair
        if tier_pair[0] is not None and am_last and tier_pair[1] != "tier_0_publisher_npi":
            surnames_by_npi[tier_pair[0]].add(am_last)

    final_rows = []
    for entry_by_field in provider_entries:
        ain = require_digits_id(entry_by_field, "ain")
        chosen_npi, tier = provisional_by_ain[ain]
        if chosen_npi and tier != "tier_0_publisher_npi" and len(surnames_by_npi[chosen_npi]) > 1:
            final_rows.append((ain, None, "ambiguous_cross_surname"))
        else:
            final_rows.append((ain, chosen_npi, tier))
    return final_rows


def _match_non_publisher_row(
    entry_by_field, am_last, am_given, keys_by_office, alias_by_ak, cands_by_ak, cands_by_pk, cands_by_state_last
):
    am_sex = clean_field_text(entry_by_field, "gender").upper()
    addr_key, prem_key = keys_by_office[_office_key_tuple(entry_by_field)]
    ak_cands = list(cands_by_ak.get(addr_key, ())) if addr_key else []
    if addr_key and addr_key in alias_by_ak:
        ak_cands.extend(cands_by_ak.get(alias_by_ak[addr_key], ()))
    tier1a_npis = {cand["npi"] for cand in ak_cands if is_exact_clinician_match(am_last, am_given, cand, am_sex)}
    if len(tier1a_npis) == 1:
        return next(iter(tier1a_npis)), "tier_1a_address_key"
    if len(tier1a_npis) > 1:
        return None, "ambiguous"

    pk_cands = cands_by_pk.get(prem_key, ()) if prem_key else ()
    tier1b_npis = {cand["npi"] for cand in pk_cands if is_exact_clinician_match(am_last, am_given, cand, am_sex)}
    if len(tier1b_npis) == 1:
        return next(iter(tier1b_npis)), "tier_1b_premise_key"
    if len(tier1b_npis) > 1:
        return None, "ambiguous"

    return _match_state_tiers(entry_by_field, am_last, am_given, am_sex, cands_by_state_last)


def _match_state_tiers(entry_by_field, am_last, am_given, am_sex, cands_by_state_last):
    state = clean_field_text(entry_by_field, "stdState").upper()
    exact_candidates = [
        cand
        for cand in cands_by_state_last.get((state, am_last), ())
        if is_exact_clinician_match(am_last, am_given, cand, am_sex)
    ]
    phone10 = _clean_phone10(clean_field_text(entry_by_field, "phone"))
    if phone10:
        tier2a_npis = {cand["npi"] for cand in exact_candidates if phone10 in (cand.get("phones") or ())}
        if len(tier2a_npis) == 1:
            return next(iter(tier2a_npis)), "tier_2a_phone"
        if len(tier2a_npis) > 1:
            return None, "ambiguous"

    zip5 = clean_field_text(entry_by_field, "stdZip")[:5]
    if zip5:
        tier2b_npis = {cand["npi"] for cand in exact_candidates if zip5 in (cand.get("zips") or ())}
        if len(tier2b_npis) == 1:
            return next(iter(tier2b_npis)), "tier_2b_zip5"
        if len(tier2b_npis) > 1:
            return None, "ambiguous"

    tier3_npis = {cand["npi"] for cand in exact_candidates}
    if len(tier3_npis) == 1:
        return next(iter(tier3_npis)), "tier_3_state_unique"
    if len(tier3_npis) > 1:
        return None, "ambiguous"
    return None, "unmatched"


def empty_reference_index():
    """Construct an empty reference index when database tables are absent in unit tests."""
    return {
        "publisher_meta_by_npi": {},
        "alias_by_ak": {},
        "cands_by_ak": defaultdict(list),
        "cands_by_pk": defaultdict(list),
        "cands_by_state_last": defaultdict(list),
    }


async def load_reference_index_from_db(directory, provider_entries, keys_by_office, cancel_check):
    """Query entity_address_unified, address_alias_v1, and npi in bounded read-only batches."""
    index_by_kind = empty_reference_index()
    if not provider_entries or (_FACTORY.get() is None and _PUBLISHER.get() is None):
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
        await _query_publisher_npis(driver, schema, provider_entries, index_by_kind, cancel_check)
        pub_meta = index_by_kind["publisher_meta_by_npi"]
        non_pub_entries = [
            entry
            for entry in provider_entries
            if not _is_publisher_npi_acceptable(
                clean_field_text(entry, "npi"), clean_field_text(entry, "name"), pub_meta
            )
        ]
        if not non_pub_entries:
            return index_by_kind
        dental_by_npi = await _load_active_dental_clinicians(driver, schema, cancel_check)
        if not dental_by_npi:
            return index_by_kind
        await _query_address_candidates(
            driver, schema, has_alias, non_pub_entries, keys_by_office, dental_by_npi, index_by_kind, cancel_check
        )
        await _query_state_dental_candidates(
            driver, schema, non_pub_entries, keys_by_office, dental_by_npi, index_by_kind, cancel_check
        )
    return index_by_kind


async def _load_active_dental_clinicians(driver, schema, cancel_check):
    npi_rel = storage_relation(schema, "npi")
    await cancel_check()
    rows = await driver.fetch(
        f"SELECT n.npi::text AS npi, "
        f"n.provider_last_name AS l1, n.provider_first_name AS f1, n.provider_middle_name AS m1, "
        f"n.provider_other_last_name AS l2, n.provider_other_first_name AS f2, n.provider_other_middle_name AS m2, "
        f"n.provider_sex_code AS sex "
        f"FROM {npi_rel} n "
        f"WHERE {_ACTIVE_TYPE1_DENTAL_SQL}"
    )
    return {rec["npi"]: dict(rec) for rec in rows}


async def _query_publisher_npis(driver, schema, provider_entries, index_by_kind, cancel_check):
    pub_npis = sorted({int(npi) for entry in provider_entries if is_valid_npi(npi := clean_field_text(entry, "npi"))})
    npi_rel = storage_relation(schema, "npi")
    for batch in batched(pub_npis, _NPI_BATCH_SIZE):
        await cancel_check()
        fetched = await driver.fetch(
            f"SELECT npi::text AS npi, coalesce(entity_type_code, 0)::int AS et, "
            f"provider_last_name AS l1, provider_first_name AS f1, "
            f"provider_other_last_name AS l2, provider_other_first_name AS f2 "
            f"FROM {npi_rel} WHERE npi = ANY($1::bigint[])",
            list(batch),
        )
        for rec in fetched:
            toks = set(
                clean_name_tokens(rec["l1"])
                + clean_name_tokens(rec["f1"])
                + clean_name_tokens(rec["l2"])
                + clean_name_tokens(rec["f2"])
            )
            index_by_kind["publisher_meta_by_npi"][rec["npi"]] = (rec["et"], toks)


def _has_tier1a_decision(entry_by_field, am_last, am_given, keys_by_office, index_by_kind):
    am_sex = clean_field_text(entry_by_field, "gender").upper()
    addr_key, _ = keys_by_office[_office_key_tuple(entry_by_field)]
    ak_cands = list(index_by_kind["cands_by_ak"].get(addr_key, ())) if addr_key else []
    if addr_key and addr_key in index_by_kind["alias_by_ak"]:
        ak_cands.extend(index_by_kind["cands_by_ak"].get(index_by_kind["alias_by_ak"][addr_key], ()))
    return any(is_exact_clinician_match(am_last, am_given, cand, am_sex) for cand in ak_cands)


async def _query_address_candidates(
    driver, schema, has_alias, non_pub_entries, keys_by_office, dental_by_npi, index_by_kind, cancel_check
):
    needed_aks = sorted({ak for entry in non_pub_entries if (ak := keys_by_office[_office_key_tuple(entry)][0])})
    if has_alias and needed_aks:
        alias_rel = storage_relation(schema, "address_alias_v1")
        for batch in batched(needed_aks, _ADDRESS_BATCH_SIZE):
            await cancel_check()
            alias_rows = await driver.fetch(
                f"SELECT source_address_key::text AS src, target_address_key::text AS tgt "
                f"FROM {alias_rel} WHERE source_address_key = ANY($1::uuid[])",
                list(batch),
            )
            for rec in alias_rows:
                index_by_kind["alias_by_ak"][rec["src"]] = rec["tgt"]
    expanded_aks = sorted(set(needed_aks) | set(index_by_kind["alias_by_ak"].values()))
    await _fetch_unified_keys(
        driver, schema, "address_key", expanded_aks, dental_by_npi, index_by_kind["cands_by_ak"], cancel_check
    )
    needed_pks = sorted(
        {
            pk
            for entry in non_pub_entries
            if (pk := keys_by_office[_office_key_tuple(entry)][1])
            and not _has_tier1a_decision(
                entry, *parse_clinician_name(clean_field_text(entry, "name")), keys_by_office, index_by_kind
            )
        }
    )
    await _fetch_unified_keys(
        driver, schema, "premise_key", needed_pks, dental_by_npi, index_by_kind["cands_by_pk"], cancel_check
    )


async def _fetch_unified_keys(driver, schema, column, key_values, dental_by_npi, target_by_key, cancel_check):
    if not key_values:
        return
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
        for rec in await driver.fetch(sql, list(batch)):
            cand_by_field = dental_by_npi.get(rec["npi"])
            key_val = rec["k"]
            if cand_by_field is not None and key_val:
                pair = (key_val, rec["npi"])
                if pair not in seen_pairs:
                    seen_pairs.add(pair)
                    target_by_key[key_val].append(cand_by_field)


def _has_tier1_decision(entry_by_field, am_last, am_given, keys_by_office, index_by_kind):
    if _has_tier1a_decision(entry_by_field, am_last, am_given, keys_by_office, index_by_kind):
        return True
    am_sex = clean_field_text(entry_by_field, "gender").upper()
    _, prem_key = keys_by_office[_office_key_tuple(entry_by_field)]
    pk_cands = index_by_kind["cands_by_pk"].get(prem_key, ()) if prem_key else ()
    return any(is_exact_clinician_match(am_last, am_given, cand, am_sex) for cand in pk_cands)


def _surnames_needed_by_state(non_pub_entries, keys_by_office, index_by_kind):
    surnames_by_state = defaultdict(set)
    for entry in non_pub_entries:
        state = clean_field_text(entry, "stdState").upper()
        am_last, am_given = parse_clinician_name(clean_field_text(entry, "name"))
        if not state or not am_last:
            continue
        if _has_tier1_decision(entry, am_last, am_given, keys_by_office, index_by_kind):
            continue
        surnames_by_state[state].add(am_last)
    return surnames_by_state


def _matching_dental_clinicians(dental_by_npi, wanted_surnames):
    clinicians_by_npi = {}
    for npi, cand_by_field in dental_by_npi.items():
        surnames = sorted(
            {
                surname
                for lk in ("l1", "l2")
                if (surname := "".join(clean_name_tokens(cand_by_field.get(lk)))) in wanted_surnames
            }
        )
        if surnames:
            clinicians_by_npi[npi] = (cand_by_field, surnames)
    return clinicians_by_npi


async def _query_state_dental_candidates(
    driver, schema, non_pub_entries, keys_by_office, dental_by_npi, index_by_kind, cancel_check
):
    surnames_by_state = _surnames_needed_by_state(non_pub_entries, keys_by_office, index_by_kind)
    if not surnames_by_state:
        return
    wanted_surnames = set().union(*surnames_by_state.values())
    clinicians_by_npi = _matching_dental_clinicians(dental_by_npi, wanted_surnames)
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
    npi_ints = sorted(int(npi) for npi in clinicians_by_npi)
    for batch in batched(npi_ints, _NPI_BATCH_SIZE):
        await cancel_check()
        for loc_rec in await driver.fetch(loc_sql, list(batch)):
            state_surnames = surnames_by_state.get(loc_rec["st"])
            if not state_surnames:
                continue
            base_cand, cand_surnames = clinicians_by_npi[loc_rec["npi"]]
            enriched_by_field = {**base_cand, "zips": loc_rec["zips"], "phones": loc_rec["phones"]}
            for surname in cand_surnames:
                if surname in state_surnames:
                    index_by_kind["cands_by_state_last"][loc_rec["st"], surname].append(enriched_by_field)
