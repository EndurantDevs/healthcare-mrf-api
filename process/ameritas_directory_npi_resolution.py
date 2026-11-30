# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Deterministic set-based NPI resolution for Ameritas dental rows via canonical address keys."""

import re
from collections import defaultdict
from itertools import batched, zip_longest

from db.plan_release_storage import storage_identifier, storage_relation
from process.ameritas_directory_normalization import clean_field_text, require_digits_id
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
    parse_clinician_display_name,
    select_office_clinician,
    select_unique_with_sex_tiebreak,
)
from process.ext import address_fast
from process.provider_directory_generic_source_policy import (
    _FACTORY,
    _PUBLISHER,
    source_readonly_transaction,
)
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.provider_directory_projection_stage import _copy_driver

_DENTAL_TAXONOMY_PREFIXES = ("122", "124Q", "126")
_DENTAL_EXACT_TAXONOMIES = frozenset({"204E00000X"})
_SUPPLEMENTAL_OFFICE_TAXONOMIES = (
    "390200000X",  # Student in an Organized Health Care Education/Training Program
    "207L00000X",  # Anesthesiology
    "207LP2900X",  # Pain Medicine
    "207LP3000X",  # Pediatric Anesthesiology
    "261QD0000X",  # Dental Clinic/Center
)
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


_is_given_sequence_compatible = is_given_sequence_compatible


def parse_clinician_name(raw_name):
    """Return the joined surname and given tokens consumed by older directory callers."""
    name = parse_clinician_display_name(raw_name)
    return name.surname, name.given_tokens


def is_exact_clinician_match(am_last, am_given, candidate_by_field, am_sex):
    """Check exact names and an optional sex veto for older directory callers."""
    sex = (candidate_by_field.get("provider_sex_code") or candidate_by_field.get("sex") or "").strip().upper()
    if am_sex in {"M", "F"} and sex in {"M", "F"} and am_sex != sex:
        return False
    if "provider_last_name" not in candidate_by_field and "provider_other_last_name" not in candidate_by_field:
        candidate_by_field = {
            "provider_last_name": candidate_by_field.get("l1"),
            "provider_first_name": candidate_by_field.get("f1"),
            "provider_middle_name": candidate_by_field.get("m1"),
            "provider_other_last_name": candidate_by_field.get("l2"),
            "provider_other_first_name": candidate_by_field.get("f2"),
            "provider_other_middle_name": candidate_by_field.get("m2"),
        }
    return (
        classify_clinician_name(ClinicianName(am_last, [], am_given), candidate_by_field, context="exact") is not None
    )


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
    distinct_offices = list(dict.fromkeys(_office_key_tuple(entry_by_field) for entry_by_field in provider_entries))
    if not distinct_offices:
        return {}
    canonical_entries = address_fast.canonicalize_batch((*office, "US") for office in distinct_offices)
    return {
        office: (canonical["address_key"], canonical["premise_key"])
        for office, canonical in zip(distinct_offices, canonical_entries, strict=True)
    }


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
    row_tokens = set(clean_name_tokens(raw_name)) | set(parse_clinician_display_name(raw_name).surname_tokens)
    return bool(row_tokens & name_token_set)


def _cand_map(cands):
    return {cand["npi"]: cand for cand in cands}


def _match_office_pool(name, sex, dental_cands, supp_cands, prefix):
    selection = select_office_clinician(name, dental_cands, sex=sex, exact_only=supp_cands)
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


def _office_decision_key(entry):
    return (_office_key_tuple(entry), clean_field_text(entry, "name"), clean_field_text(entry, "gender"))


def _match_non_publisher_row(entry_by_field, name, keys_by_office, ref_by_kind):
    if decision := ref_by_kind["office_decisions"].get(_office_decision_key(entry_by_field)):
        return decision
    am_sex = clean_field_text(entry_by_field, "gender").upper()
    _, prem_key = keys_by_office[_office_key_tuple(entry_by_field)]
    ak_cands, supp_ak = _ak_pools(entry_by_field, keys_by_office, ref_by_kind)
    npi, tier, cand = _match_office_pool(name, am_sex, ak_cands, supp_ak, "tier_1a")
    if npi is not None or tier == "office_ambiguous":
        return npi, tier, cand

    pk_cands = ref_by_kind["cands_by_pk"].get(prem_key, ()) if prem_key else ()
    supp_pk = ref_by_kind["supp_by_pk"].get(prem_key, ()) if prem_key else ()
    npi, tier, cand = _match_office_pool(name, am_sex, pk_cands, supp_pk, "tier_1b")
    if npi is not None or tier == "office_ambiguous":
        return npi, tier, cand

    return _match_state_tiers(entry_by_field, name, am_sex, ref_by_kind)


def _match_state_tiers(entry_by_field, name, am_sex, ref_by_kind):
    state = clean_field_text(entry_by_field, "stdState").upper()
    exact_cands = [
        cand
        for cand in ref_by_kind["cands_by_state_last"].get((state, name.surname), ())
        if classify_clinician_name(name, cand, context="exact")
    ]
    cand_by_npi = _cand_map(exact_cands)
    phone10 = _clean_phone10(clean_field_text(entry_by_field, "phone"))
    if phone10:
        npi, is_ambig = select_unique_with_sex_tiebreak(
            exact_cands, lambda cand: phone10 in (cand.get("phones") or ()), am_sex
        )
        if npi is not None:
            return npi, "tier_2a_phone", cand_by_npi[npi]
        if is_ambig:
            return None, "ambiguous", None

    zip5 = clean_field_text(entry_by_field, "stdZip")[:5]
    if zip5:
        npi, is_ambig = select_unique_with_sex_tiebreak(
            exact_cands, lambda cand: zip5 in (cand.get("zips") or ()), am_sex
        )
        if npi is not None:
            return npi, "tier_2b_zip5", cand_by_npi[npi]
        if is_ambig:
            return None, "ambiguous", None

    npi, is_ambig = select_unique_with_sex_tiebreak(exact_cands, lambda _cand: True, am_sex)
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
        npi, is_ambig = select_unique_with_sex_tiebreak(list(tok_by_npi.values()), lambda _cand: True, am_sex)
        if npi is not None:
            return npi, "tier_2b_compound_zip5", tok_by_npi[npi]
        if is_ambig:
            return None, "ambiguous", None

    return None, "unmatched", None


def _has_compatible_anchor_middles(sibling_evidence):
    """Check all overlapping positions, allowing an initial beside its full form."""
    middles = (middle for _, middle, _ in sibling_evidence if middle)
    for position in zip_longest(*middles, fillvalue=""):
        tokens = {token for token in position if token}
        if len({token[0] for token in tokens}) > 1 or sum(len(token) > 1 for token in tokens) > 1:
            return False
    return True


def _propagate_sibling_offices(provider_entries, parsed_by_ain, provisional_by_ain):
    pending = defaultdict(dict)
    for entry in provider_entries:
        ain = require_digits_id(entry, "ain")
        last, _, given = parsed_by_ain[ain]
        state = clean_field_text(entry, "stdState").upper()
        if provisional_by_ain[ain][1] == "unmatched" and state and last and len(given) > 1 and len(given[1]) > 1:
            pending[state, last, given[0]][ain] = tuple(given[1:])
    if not pending:
        return
    anchors = defaultdict(set)
    for entry in provider_entries:
        ain = require_digits_id(entry, "ain")
        npi, tier, cand = provisional_by_ain[ain]
        last, _, given = parsed_by_ain[ain]
        if not npi or not given:
            continue
        key = (clean_field_text(entry, "stdState").upper(), last, given[0])
        if key in pending:
            is_direct = tier in {
                "tier_0_publisher_npi",
                "tier_1a_address_key",
                "tier_1b_premise_key",
                "tier_1a_compound_last",
                "tier_1b_compound_last",
            }
            corroborates = is_direct and (cand is None or is_sibling_middle_compatible(given, cand))
            anchors[key].add((npi, tuple(given[1:]), corroborates))
    for key, sibling_evidence in anchors.items():
        npis = {npi for npi, _, _ in sibling_evidence}
        if len(npis) != 1:
            continue
        middles = {middle for _, middle, trusted in sibling_evidence if trusted and middle}
        if not middles or not _has_compatible_anchor_middles(sibling_evidence):
            continue
        for ain, middle in pending[key].items():
            if middle in middles:
                provisional_by_ain[ain] = (next(iter(npis)), "tier_4_sibling_office", None)


def resolve_rows_from_reference_index(provider_entries, keys_by_office, reference_index):
    """Apply calibrated Rules 1-7 + sibling propagation without guessing across ambiguous candidates."""
    pub_meta = reference_index["publisher_meta_by_npi"]
    parsed_by_ain = {}
    provisional_by_ain = {}

    for entry_by_field in provider_entries:
        ain = require_digits_id(entry_by_field, "ain")
        raw_name = clean_field_text(entry_by_field, "name")
        name = parse_clinician_display_name(raw_name)
        parsed_by_ain[ain] = name
        raw_npi = clean_field_text(entry_by_field, "npi")
        if _is_publisher_npi_acceptable(raw_npi, raw_name, pub_meta):
            provisional_by_ain[ain] = (raw_npi, "tier_0_publisher_npi", None)
            continue
        npi, tier, cand = _match_non_publisher_row(entry_by_field, name, keys_by_office, reference_index)
        provisional_by_ain[ain] = (npi, tier, cand)

    _propagate_sibling_offices(provider_entries, parsed_by_ain, provisional_by_ain)

    surname_records_by_npi = defaultdict(list)
    for ain, (chosen_npi, _, _) in provisional_by_ain.items():
        if chosen_npi:
            surname_records_by_npi[chosen_npi].append(parsed_by_ain[ain])
    incompatible_npis = {npi for npi, recs in surname_records_by_npi.items() if not is_surname_group_compatible(recs)}

    final_rows = []
    for entry_by_field in provider_entries:
        ain = require_digits_id(entry_by_field, "ain")
        chosen_npi, tier, _ = provisional_by_ain[ain]
        if tier == "office_ambiguous":
            final_rows.append((ain, None, "ambiguous"))
        elif chosen_npi and tier != "tier_0_publisher_npi" and chosen_npi in incompatible_npis:
            final_rows.append((ain, None, "ambiguous_cross_surname"))
        else:
            final_rows.append((ain, chosen_npi, tier))
    return final_rows


def empty_reference_index():
    """Construct an empty reference index when database tables are absent in unit tests."""
    return {
        "publisher_meta_by_npi": {},
        "office_decisions": {},
        "alias_by_ak": {},
        "cands_by_ak": defaultdict(list),
        "cands_by_pk": defaultdict(list),
        "supp_by_ak": defaultdict(list),
        "supp_by_pk": defaultdict(list),
        "cands_by_state_last": defaultdict(list),
        "cands_by_state_tok": defaultdict(list),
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
        await _query_address_candidates(
            driver,
            (schema, has_alias),
            non_pub_entries,
            keys_by_office,
            dental_by_npi,
            index_by_kind,
            cancel_check,
        )
        await _query_state_dental_candidates(
            driver, schema, non_pub_entries, keys_by_office, dental_by_npi, index_by_kind, cancel_check
        )
    return index_by_kind


async def _load_active_dental_clinicians(driver, schema, cancel_check):
    npi_rel = storage_relation(schema, "npi")
    await cancel_check()
    rows = await driver.fetch(f"SELECT {_NPI_PERSON_COLUMNS} FROM {npi_rel} n WHERE {_ACTIVE_TYPE1_DENTAL_SQL}")
    return {rec["npi"]: dict(rec) for rec in rows}


async def _load_supplemental_office_clinicians(driver, schema, office_npis, cancel_check):
    npi_rel = storage_relation(schema, "npi")
    clinicians_by_npi = {}
    for batch in batched(office_npis, _NPI_BATCH_SIZE):
        await cancel_check()
        rows = await driver.fetch(
            f"SELECT {_NPI_PERSON_COLUMNS} FROM {npi_rel} n WHERE n.npi = ANY($2::bigint[]) AND {_ACTIVE_TYPE1_SUPPLEMENTAL_SQL}",
            list(_SUPPLEMENTAL_OFFICE_TAXONOMIES),
            list(batch),
        )
        clinicians_by_npi.update((row["npi"], dict(row)) for row in rows)
    return clinicians_by_npi


async def _query_publisher_npis(driver, schema, provider_entries, index_by_kind, cancel_check):
    pub_npis = sorted({int(npi) for entry in provider_entries if is_valid_npi(npi := clean_field_text(entry, "npi"))})
    npi_rel = storage_relation(schema, "npi")
    for batch in batched(pub_npis, _NPI_BATCH_SIZE):
        await cancel_check()
        fetched = await driver.fetch(
            f"SELECT npi::text AS npi, coalesce(entity_type_code, 0)::int AS et, "
            f"provider_last_name, provider_first_name, "
            f"provider_other_last_name, provider_other_first_name "
            f"FROM {npi_rel} WHERE npi = ANY($1::bigint[])",
            list(batch),
        )
        for rec in fetched:
            toks = set(
                clean_surname_tokens(rec["provider_last_name"])
                + clean_name_tokens(rec["provider_first_name"])
                + clean_surname_tokens(rec["provider_other_last_name"])
                + clean_name_tokens(rec["provider_other_first_name"])
            )
            index_by_kind["publisher_meta_by_npi"][rec["npi"]] = (rec["et"], toks)


def _parsed_entry(entry_by_field):
    raw_name = clean_field_text(entry_by_field, "name")
    return parse_clinician_display_name(raw_name)


def _has_office_pool_decision(entry_by_field, name_parts, pools, prefix, index_by_kind):
    am_sex = clean_field_text(entry_by_field, "gender").upper()
    decision = _match_office_pool(name_parts, am_sex, *pools, prefix)
    if decision[1] == "unmatched":
        return False
    index_by_kind["office_decisions"][_office_decision_key(entry_by_field)] = decision
    return True


def _ak_pools(entry_by_field, keys_by_office, index_by_kind):
    addr_key, _ = keys_by_office[_office_key_tuple(entry_by_field)]
    ak_cands = list(index_by_kind["cands_by_ak"].get(addr_key, ())) if addr_key else []
    supp_ak = list(index_by_kind["supp_by_ak"].get(addr_key, ())) if addr_key else []
    if addr_key and (target_ak := index_by_kind["alias_by_ak"].get(addr_key)):
        ak_cands.extend(index_by_kind["cands_by_ak"].get(target_ak, ()))
        supp_ak.extend(index_by_kind["supp_by_ak"].get(target_ak, ()))
    return ak_cands, supp_ak


async def _query_address_candidates(
    driver, schema_opts, non_pub_entries, keys_by_office, dental_by_npi, index_by_kind, cancel_check
):
    schema, has_alias = schema_opts
    needed_aks = sorted({ak for entry in non_pub_entries if (ak := keys_by_office[_office_key_tuple(entry)][0])})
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
        dental_by_npi,
        (index_by_kind["cands_by_ak"], index_by_kind["supp_by_ak"]),
        cancel_check,
    )
    needed_pks = set()
    for entry in non_pub_entries:
        pools = _ak_pools(entry, keys_by_office, index_by_kind)
        if not _has_office_pool_decision(entry, _parsed_entry(entry), pools, "tier_1a", index_by_kind):
            if pk := keys_by_office[_office_key_tuple(entry)][1]:
                needed_pks.add(pk)
    await _fetch_unified_keys(
        driver,
        schema,
        "premise_key",
        sorted(needed_pks),
        dental_by_npi,
        (index_by_kind["cands_by_pk"], index_by_kind["supp_by_pk"]),
        cancel_check,
    )


async def _fetch_unified_keys(driver, schema, column, key_values, dental_by_npi, target_maps, cancel_check):
    if not key_values:
        return
    dental_targets, supp_targets = target_maps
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
        records = await driver.fetch(sql, list(batch))
        unknown_npis = {int(rec["npi"]) for rec in records if rec["k"] and rec["npi"] not in dental_by_npi}
        supp_by_npi = await _load_supplemental_office_clinicians(driver, schema, sorted(unknown_npis), cancel_check)
        for rec in records:
            key_val, npi_val = rec["k"], rec["npi"]
            if not key_val or (key_val, npi_val) in seen_pairs:
                continue
            if (cand := dental_by_npi.get(npi_val)) is not None:
                seen_pairs.add((key_val, npi_val))
                dental_targets[key_val].append(cand)
            elif (cand := supp_by_npi.get(npi_val)) is not None:
                seen_pairs.add((key_val, npi_val))
                supp_targets[key_val].append(cand)


def _has_tier1_decision(entry_by_field, name, keys_by_office, index_by_kind):
    if _office_decision_key(entry_by_field) in index_by_kind["office_decisions"]:
        return True
    _, prem_key = keys_by_office[_office_key_tuple(entry_by_field)]
    pk_cands = index_by_kind["cands_by_pk"].get(prem_key, ()) if prem_key else ()
    supp_pk = index_by_kind["supp_by_pk"].get(prem_key, ()) if prem_key else ()
    return _has_office_pool_decision(entry_by_field, name, (pk_cands, supp_pk), "tier_1b", index_by_kind)


def _surnames_and_tokens_needed(non_pub_entries, keys_by_office, index_by_kind):
    surnames_by_state = defaultdict(set)
    tokens_by_state = defaultdict(set)
    for entry in non_pub_entries:
        state = clean_field_text(entry, "stdState").upper()
        name = _parsed_entry(entry)
        if not state or not name.surname:
            continue
        if _has_tier1_decision(entry, name, keys_by_office, index_by_kind):
            continue
        surnames_by_state[state].add(name.surname)
        if clean_field_text(entry, "stdZip")[:5]:
            tokens_by_state[state].update(compound_lookup_tokens(name.surname_tokens, name.given_tokens))
    return surnames_by_state, tokens_by_state


def _matching_dental_clinicians(dental_by_npi, wanted_surnames, wanted_tokens):
    clinicians_by_npi = {}
    for npi, cand_by_field in dental_by_npi.items():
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


async def _query_state_dental_candidates(
    driver, schema, non_pub_entries, keys_by_office, dental_by_npi, index_by_kind, cancel_check
):
    surnames_by_state, tokens_by_state = _surnames_and_tokens_needed(non_pub_entries, keys_by_office, index_by_kind)
    if not surnames_by_state and not tokens_by_state:
        return
    wanted_surnames = set().union(*surnames_by_state.values()) if surnames_by_state else set()
    wanted_tokens = set().union(*tokens_by_state.values()) if tokens_by_state else set()
    clinicians_by_npi = _matching_dental_clinicians(dental_by_npi, wanted_surnames, wanted_tokens)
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
