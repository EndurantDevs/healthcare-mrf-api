# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Indexed procedure benchmark, state index, and Top 25 metro dispersion aggregators."""

from __future__ import annotations

import asyncio
import bisect
import os
import re
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from sqlalchemy import text

from process.hospital_pricing_catalog import (
    CURATED_PROCEDURE_BY_KEY,
    CURATED_SHOPPABLE_PROCEDURES,
    MIN_DEFAULT_EXTRA_PRICE_USD,
    MIN_METRO_HOSPITALS_PRICED,
    MIN_PAIRED_HOSPITALS,
    MIN_STATE_HOSPITALS_PRICED,
    PriceObservation,
    ShoppableProcedure,
    linear_quantile,
    round_metric,
    select_version_observation,
    summarize_price_observations,
)
from process.hospital_pricing_metros import (
    METRO_BY_CBSA,
    US_STATE_CODES_51,
    HospitalGeoProfile,
)

_VERSION_BATCH_SIZE = 32
_SERVICE_PAIR_CHUNK_SIZE = 1_000
_DECODE_WORKERS = min(4, max(1, os.cpu_count() or 2))
_MAX_SELECTOR_REFS = 10_000
_MAX_U32_LIMIT = 1 << 32
_CPT_CODE_RE = re.compile(r"^[0-9]{5}$")
_HCPCS_CODE_RE = re.compile(r"^[A-Z][0-9]{4}$")
_IDENTIFIER_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,62}\Z")


def _qualified(schema_name: str, table_name: str) -> str:
    if _IDENTIFIER_RE.fullmatch(schema_name) is None or _IDENTIFIER_RE.fullmatch(table_name) is None:
        raise ValueError("Relation identifier is invalid")
    return f'"{schema_name}"."{table_name}"'


async def _can_select_table(session: Any, schema_name: str, table_name: str) -> bool:
    if _IDENTIFIER_RE.fullmatch(schema_name) is None or _IDENTIFIER_RE.fullmatch(table_name) is None:
        return False
    probe = await session.execute(
        text("SELECT to_regclass(:rel) IS NOT NULL AND has_table_privilege(current_user, to_regclass(:rel), 'SELECT')"),
        {"rel": _qualified(schema_name, table_name)},
    )
    return probe.scalar() is True


def _classify_claims_code(raw_code: object) -> tuple[str, str] | None:
    if not isinstance(raw_code, str):
        return None
    normalized = raw_code.strip().upper()
    if _CPT_CODE_RE.fullmatch(normalized):
        return ("CPT", normalized)
    if _HCPCS_CODE_RE.fullmatch(normalized):
        return ("HCPCS", normalized)
    return None


async def fetch_extra_claims_codes(
    session: Any,
    db_schema: str,
    extra_count: int,
) -> list[ShoppableProcedure]:
    """Fetch optional high-volume CPT/HCPCS codes from pricing_procedure beyond the curated catalog."""
    if extra_count <= 0:
        return []
    curated_keys = set(CURATED_PROCEDURE_BY_KEY)
    if not await _can_select_table(session, db_schema, "pricing_procedure"):
        return []
    proc_records = (
        (
            await session.execute(
                text(
                    "SELECT reported_code AS code_text "
                    f"FROM {_qualified(db_schema, 'pricing_procedure')} "
                    "WHERE reported_code IS NOT NULL "
                    "ORDER BY COALESCE(total_services, 0) DESC, reported_code ASC "
                    "LIMIT :fetch_limit"
                ),
                {"fetch_limit": extra_count + len(curated_keys) + 25},
            )
        )
        .mappings()
        .all()
    )

    extra_procedures: list[ShoppableProcedure] = []
    seen_keys = set(curated_keys)
    for entry in proc_records:
        classified = _classify_claims_code(entry.get("code_text"))
        if classified is None or classified in seen_keys:
            continue
        seen_keys.add(classified)
        code_type, code = classified
        extra_procedures.append(
            ShoppableProcedure(code_type, code, code, "Claims", MIN_DEFAULT_EXTRA_PRICE_USD, "outpatient")
        )
        if len(extra_procedures) >= extra_count:
            break
    return extra_procedures


async def _fetch_selector_pages_batch(
    session: Any,
    db_schema: str,
    version_ids: Sequence[str],
    key_hashes: Sequence[bytes],
) -> list[Mapping[str, Any]]:
    data_block_table = _qualified(db_schema, "hospital_price_data_block")
    root_table = _qualified(db_schema, "hospital_price_packed_root")
    query = text(
        f"""WITH target_versions AS (
                SELECT r.version_id, r.format_version
                FROM unnest(CAST(:version_ids AS varchar[])) AS req(version_id)
                JOIN {root_table} AS r
                  ON r.version_id = req.version_id
            ),
            wanted_keys AS (
                SELECT key_ordinal, key_sha256
                FROM unnest(CAST(:key_hashes AS bytea[])) WITH ORDINALITY AS k(key_sha256, key_ordinal)
            ),
            matched_owners AS (
                SELECT tv.version_id, tv.format_version, wk.key_ordinal, pred.logical_first
                FROM target_versions AS tv
                CROSS JOIN wanted_keys AS wk
                CROSS JOIN LATERAL (
                    SELECT b.logical_first, b.parent_sha256
                    FROM {data_block_table} AS b
                    WHERE b.version_id = tv.version_id
                      AND b.block_kind = 3
                      AND (
                          (tv.format_version = 1 AND b.key_sha256 = wk.key_sha256)
                          OR (tv.format_version = 2 AND b.key_sha256 <= wk.key_sha256)
                      )
                    ORDER BY b.key_sha256 DESC, b.logical_first
                    LIMIT 1
                ) AS pred
                WHERE tv.format_version = 1 OR pred.parent_sha256 >= wk.key_sha256
            )
            SELECT mo.version_id, mo.key_ordinal, b.page_index, b.payload
            FROM matched_owners AS mo
            JOIN {data_block_table} AS b
              ON b.version_id = mo.version_id
             AND b.block_kind = 3
             AND b.logical_first = mo.logical_first
            ORDER BY mo.version_id, mo.key_ordinal, b.page_index"""
    )
    return list(
        (await session.execute(query, {"version_ids": list(version_ids), "key_hashes": list(key_hashes)}))
        .mappings()
        .all()
    )


async def _fetch_service_blocks_batch(
    session: Any,
    db_schema: str,
    version_charge_pairs: Sequence[tuple[str, int]],
) -> list[Mapping[str, Any]]:
    if not version_charge_pairs:
        return []
    data_block_table = _qualified(db_schema, "hospital_price_data_block")
    query = text(
        f"""WITH wanted_charges AS (
                SELECT version_id, charge_key
                FROM unnest(
                    CAST(:version_ids AS varchar[]),
                    CAST(:charge_keys AS bigint[])
                ) AS req(version_id, charge_key)
            ),
            selected_blocks AS (
                SELECT DISTINCT wc.version_id, blk.block_ordinal
                FROM wanted_charges AS wc
                CROSS JOIN LATERAL (
                    SELECT candidate.block_ordinal, candidate.secondary_first, candidate.secondary_count
                    FROM {data_block_table} AS candidate
                    WHERE candidate.version_id = wc.version_id
                      AND candidate.block_kind = 1
                      AND candidate.secondary_first <= wc.charge_key
                    ORDER BY candidate.secondary_first DESC
                    LIMIT 1
                ) AS blk
                WHERE wc.charge_key < blk.secondary_first + blk.secondary_count
            )
            SELECT b.version_id, b.block_ordinal, b.logical_first, b.logical_count,
                   b.secondary_first, b.secondary_count, b.payload
            FROM selected_blocks AS sb
            JOIN {data_block_table} AS b
              ON b.version_id = sb.version_id
             AND b.block_kind = 1
             AND b.block_ordinal = sb.block_ordinal
            ORDER BY b.version_id, b.block_ordinal"""
    )
    return list(
        (
            await session.execute(
                query,
                {
                    "version_ids": [pair[0] for pair in version_charge_pairs],
                    "charge_keys": [pair[1] for pair in version_charge_pairs],
                },
            )
        )
        .mappings()
        .all()
    )


def _decode_all_selector_page_refs(
    native_module: Any,
    payload_bytes: bytes,
    code_type: str,
    code: str,
) -> list[int]:
    collected_refs: list[int] = []
    next_start = 0
    while next_start < _MAX_U32_LIMIT:
        decoded_page_by_field = native_module.hospital_price_decode_selector_page(
            payload_bytes,
            "code",
            code_type,
            code,
            [(next_start, _MAX_U32_LIMIT)],
            _MAX_SELECTOR_REFS,
        )
        if not decoded_page_by_field.get("found"):
            break
        page_refs = [int(ref) for ref in (decoded_page_by_field.get("refs") or ())]
        if not page_refs:
            break
        collected_refs.extend(page_refs)
        if not decoded_page_by_field.get("truncated"):
            break
        next_cursor = page_refs[-1] + 1
        if next_cursor <= next_start:
            break
        next_start = next_cursor
    return collected_refs


def _decode_selector_refs_batch(
    native_module: Any,
    selector_records: Sequence[Mapping[str, Any]],
    procedures: Sequence[ShoppableProcedure],
) -> dict[str, dict[tuple[str, str], set[int]]]:
    charge_keys_by_ver_code: dict[str, dict[tuple[str, str], set[int]]] = {}
    for selector_record in selector_records:
        key_ordinal = int(selector_record["key_ordinal"])
        if key_ordinal < 1 or key_ordinal > len(procedures):
            continue
        proc = procedures[key_ordinal - 1]
        page_refs = _decode_all_selector_page_refs(
            native_module,
            bytes(selector_record["payload"]),
            proc.code_type,
            proc.code,
        )
        if not page_refs:
            continue
        ver_id = str(selector_record["version_id"])
        code_map = charge_keys_by_ver_code.setdefault(ver_id, {})
        code_map.setdefault((proc.code_type, proc.code), set()).update(page_refs)
    return charge_keys_by_ver_code


def _decode_block_services(
    native_module: Any,
    service_block: Mapping[str, Any],
    selected_charge_keys: Sequence[int],
) -> list[Mapping[str, Any]]:
    block_bytes = bytes(service_block["payload"])
    if hasattr(native_module, "hospital_price_decode_selected_service_block"):
        bounds = (
            int(service_block["logical_first"]),
            int(service_block["logical_count"]),
            int(service_block["secondary_first"]),
            int(service_block["secondary_count"]),
        )
        return list(
            native_module.hospital_price_decode_selected_service_block(
                block_bytes, bounds, sorted(selected_charge_keys)
            )
        )
    selected_set = set(selected_charge_keys)
    decoded_all = native_module.hospital_price_decode_service_block(block_bytes)
    return [
        {**svc, "charges": [chg for chg in svc.get("charges", ()) if chg.get("charge_key") in selected_set]}
        for svc in decoded_all
    ]


def _build_sorted_keys_by_ver(
    charge_keys_by_ver_code: Mapping[str, Mapping[tuple[str, str], set[int]]],
    chunk_pairs: Sequence[tuple[str, int]] | None,
) -> dict[str, list[int]]:
    if chunk_pairs is not None:
        by_ver: dict[str, set[int]] = {}
        for ver_id, charge_key in chunk_pairs:
            by_ver.setdefault(ver_id, set()).add(charge_key)
        return {ver_id: sorted(key_set) for ver_id, key_set in by_ver.items()}
    return {
        ver_id: sorted({ck for key_set in code_map.values() for ck in key_set})
        for ver_id, code_map in charge_keys_by_ver_code.items()
    }


def _prepare_block_decode_jobs(
    service_blocks: Sequence[Mapping[str, Any]],
    sorted_keys_by_ver: Mapping[str, list[int]],
) -> list[tuple[str, Mapping[str, Any], list[int]]]:
    jobs: list[tuple[str, Mapping[str, Any], list[int]]] = []
    for service_block in service_blocks:
        ver_id = str(service_block["version_id"])
        sorted_keys = sorted_keys_by_ver.get(ver_id)
        if not sorted_keys:
            continue
        sec_first = int(service_block["secondary_first"])
        sec_end = sec_first + int(service_block["secondary_count"])
        lo = bisect.bisect_left(sorted_keys, sec_first)
        hi = bisect.bisect_left(sorted_keys, sec_end)
        if lo < hi:
            jobs.append((ver_id, service_block, sorted_keys[lo:hi]))
    return jobs


def _compact_charge_entry(charge: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "charge_key": charge.get("charge_key"),
        "setting": charge.get("setting"),
        "billing_class": charge.get("billing_class"),
        "modifier_codes": charge.get("modifier_codes"),
        "gross_charge": charge.get("gross_charge"),
        "discounted_cash": charge.get("discounted_cash"),
        "minimum": charge.get("minimum"),
        "maximum": charge.get("maximum"),
    }


def _record_decoded_service_charges(
    ver_id: str,
    block_keys: Sequence[int],
    decoded_services: Sequence[Mapping[str, Any]],
    charge_keys_by_ver_code: Mapping[str, Mapping[tuple[str, str], set[int]]],
    charges_by_ver_code: dict[tuple[str, tuple[str, str]], list[dict[str, Any]]],
) -> None:
    ver_code_map = charge_keys_by_ver_code.get(ver_id)
    if not ver_code_map:
        return
    block_key_set = set(block_keys)
    for svc in decoded_services:
        svc_codes = {(str(entry.get("code_type")), str(entry.get("code"))) for entry in (svc.get("codes") or ())}
        svc_charges = svc.get("charges") or ()
        for code_key in svc_codes:
            wanted_keys = ver_code_map.get(code_key)
            if not wanted_keys:
                continue
            matched_charges = [
                _compact_charge_entry(chg)
                for chg in svc_charges
                if (ck := chg.get("charge_key")) in wanted_keys and ck in block_key_set
            ]
            if matched_charges:
                charges_by_ver_code.setdefault((ver_id, code_key), []).extend(matched_charges)


def _collect_chunk_charges(
    native_module: Any,
    service_blocks: list[Mapping[str, Any]] | Sequence[Mapping[str, Any]],
    charge_keys_by_ver_code: Mapping[str, Mapping[tuple[str, str], set[int]]],
    charges_by_ver_code: dict[tuple[str, tuple[str, str]], list[dict[str, Any]]],
    *,
    chunk_pairs: Sequence[tuple[str, int]] | None = None,
    clear_blocks: bool = False,
) -> None:
    try:
        sorted_keys_by_ver = _build_sorted_keys_by_ver(charge_keys_by_ver_code, chunk_pairs)
        jobs = _prepare_block_decode_jobs(service_blocks, sorted_keys_by_ver)
        if not jobs:
            return

        def _run_job(job: tuple[str, Mapping[str, Any], list[int]]) -> tuple[str, list[int], list[Mapping[str, Any]]]:
            ver_id, block_row, block_keys = job
            return ver_id, block_keys, _decode_block_services(native_module, block_row, block_keys)

        if len(jobs) > 1 and _DECODE_WORKERS > 1:
            with ThreadPoolExecutor(max_workers=_DECODE_WORKERS) as executor:
                for ver_id, block_keys, decoded_services in executor.map(_run_job, jobs, buffersize=_DECODE_WORKERS):
                    _record_decoded_service_charges(
                        ver_id, block_keys, decoded_services, charge_keys_by_ver_code, charges_by_ver_code
                    )
            return

        for job in jobs:
            ver_id, block_keys, decoded_services = _run_job(job)
            _record_decoded_service_charges(
                ver_id, block_keys, decoded_services, charge_keys_by_ver_code, charges_by_ver_code
            )
    finally:
        if clear_blocks and isinstance(service_blocks, list):
            service_blocks.clear()


def _select_batch_observations(
    charges_by_ver_code: dict[tuple[str, tuple[str, str]], list[dict[str, Any]]]
    | Mapping[tuple[str, tuple[str, str]], Sequence[Mapping[str, Any]]],
    procedure_by_key: Mapping[tuple[str, str], ShoppableProcedure],
    *,
    clear_input: bool = False,
    charge_keys_by_ver_code: dict[str, dict[tuple[str, str], set[int]]] | None = None,
) -> dict[tuple[str, str], dict[str, PriceObservation]]:
    obs_by_code: dict[tuple[str, str], dict[str, PriceObservation]] = {}
    try:
        for (ver_id, code_key), charge_entries in charges_by_ver_code.items():
            proc = procedure_by_key[code_key]
            obs = select_version_observation(
                charge_entries,
                min_price_usd=proc.min_price_usd,
                preferred_setting=proc.preferred_setting,
            )
            if obs is not None:
                obs_by_code.setdefault(code_key, {})[ver_id] = obs
        return obs_by_code
    finally:
        if clear_input and isinstance(charges_by_ver_code, dict):
            charges_by_ver_code.clear()
        if clear_input and charge_keys_by_ver_code is not None:
            charge_keys_by_ver_code.clear()


def _extract_batch_observations(
    native_module: Any,
    service_blocks: Sequence[Mapping[str, Any]],
    charge_keys_by_ver_code: Mapping[str, Mapping[tuple[str, str], set[int]]],
    procedure_by_key: Mapping[tuple[str, str], ShoppableProcedure],
) -> dict[tuple[str, str], dict[str, PriceObservation]]:
    charges_by_ver_code: dict[tuple[str, tuple[str, str]], list[dict[str, Any]]] = {}
    _collect_chunk_charges(native_module, service_blocks, charge_keys_by_ver_code, charges_by_ver_code)
    return _select_batch_observations(charges_by_ver_code, procedure_by_key)


def _prepare_batch_charge_keys(
    native_module: Any,
    selector_records: list[Mapping[str, Any]],
    procedures: Sequence[ShoppableProcedure],
) -> tuple[dict[str, dict[tuple[str, str], set[int]]], list[tuple[str, int]]]:
    try:
        charge_keys_by_ver_code = _decode_selector_refs_batch(native_module, selector_records, procedures)
        version_charge_pairs = [
            (ver_id, charge_key)
            for ver_id, code_map in charge_keys_by_ver_code.items()
            for charge_key in sorted({ck for ck_set in code_map.values() for ck in ck_set})
        ]
        return charge_keys_by_ver_code, version_charge_pairs
    finally:
        selector_records.clear()


async def _fetch_batch_observations(
    session: Any,
    db_schema: str,
    batch_versions: Sequence[str],
    procedures: Sequence[ShoppableProcedure],
    key_hashes: Sequence[bytes],
    procedure_by_key: Mapping[tuple[str, str], ShoppableProcedure],
    *,
    native_module: Any,
) -> dict[tuple[str, str], dict[str, PriceObservation]]:
    selector_records = await _fetch_selector_pages_batch(session, db_schema, batch_versions, key_hashes)
    if not selector_records:
        return {}
    charge_keys_by_ver_code, version_charge_pairs = await asyncio.to_thread(
        _prepare_batch_charge_keys, native_module, selector_records, procedures
    )
    if not version_charge_pairs:
        return {}
    charges_by_ver_code: dict[tuple[str, tuple[str, str]], list[dict[str, Any]]] = {}
    for pair_offset in range(0, len(version_charge_pairs), _SERVICE_PAIR_CHUNK_SIZE):
        chunk_pairs = version_charge_pairs[pair_offset : pair_offset + _SERVICE_PAIR_CHUNK_SIZE]
        service_blocks = await _fetch_service_blocks_batch(session, db_schema, chunk_pairs)
        await asyncio.to_thread(
            _collect_chunk_charges,
            native_module,
            service_blocks,
            charge_keys_by_ver_code,
            charges_by_ver_code,
            chunk_pairs=chunk_pairs,
            clear_blocks=True,
        )
    return await asyncio.to_thread(
        _select_batch_observations,
        charges_by_ver_code,
        procedure_by_key,
        clear_input=True,
        charge_keys_by_ver_code=charge_keys_by_ver_code,
    )


async def fetch_procedure_observations(
    session: Any,
    db_schema: str,
    version_ids: Sequence[str],
    procedures: Sequence[ShoppableProcedure],
    *,
    native_module: Any,
) -> dict[tuple[str, str], dict[str, PriceObservation]]:
    """Seek and decode deduplicated version-level charge observations for target codes."""
    unique_versions = sorted(set(version_ids))
    if not unique_versions or not procedures:
        return {}
    key_hashes = [
        bytes(native_module.hospital_price_selector_sha256("code", proc.code_type, proc.code)) for proc in procedures
    ]
    procedure_by_key = {(proc.code_type, proc.code): proc for proc in procedures}
    obs_by_code: dict[tuple[str, str], dict[str, PriceObservation]] = {}
    for offset in range(0, len(unique_versions), _VERSION_BATCH_SIZE):
        batch_versions = unique_versions[offset : offset + _VERSION_BATCH_SIZE]
        batch_obs_by_code = await _fetch_batch_observations(
            session,
            db_schema,
            batch_versions,
            procedures,
            key_hashes,
            procedure_by_key,
            native_module=native_module,
        )
        for code_key, ver_obs_map in batch_obs_by_code.items():
            obs_by_code.setdefault(code_key, {}).update(ver_obs_map)
    return obs_by_code


def _versions_by_state(profiles: Sequence[HospitalGeoProfile]) -> dict[str, set[str]]:
    by_state: dict[str, set[str]] = {}
    for profile in profiles:
        if profile.state in US_STATE_CODES_51:
            by_state.setdefault(profile.state, set()).add(profile.version_id)
    return by_state


def _versions_by_cbsa(profiles: Sequence[HospitalGeoProfile]) -> dict[str, set[str]]:
    by_cbsa: dict[str, set[str]] = {}
    for profile in profiles:
        if profile.cbsa_code in METRO_BY_CBSA:
            by_cbsa.setdefault(profile.cbsa_code, set()).add(profile.version_id)
    return by_cbsa


def _build_state_benchmark_entries(
    state_versions_by_code: Mapping[str, set[str]],
    obs_by_code: Mapping[tuple[str, str], Mapping[str, PriceObservation]],
    national_cash_by_cpt: Mapping[str, float],
) -> list[dict[str, Any]]:
    state_entries: list[dict[str, Any]] = []
    for state_code in sorted(state_versions_by_code):
        entry = _state_benchmark_entry(
            state_code, state_versions_by_code[state_code], obs_by_code, national_cash_by_cpt
        )
        if entry is not None:
            state_entries.append(entry)
    return state_entries


def _record_paired_observations(
    matched_pairs: Sequence[tuple[str, PriceObservation]],
    paired_ratios: list[float],
    ratio_ver_ids: set[str],
    beats_ver_ids: set[str],
) -> None:
    for vid, obs in matched_pairs:
        if (ratio := obs.paired_gross_to_cash_ratio()) is not None:
            paired_ratios.append(ratio)
            ratio_ver_ids.add(vid)
        if obs.paired_cash_beats_max_share() is not None:
            beats_ver_ids.add(vid)


def _state_benchmark_entry(
    state_code: str,
    state_ver_ids: set[str],
    obs_by_code: Mapping[tuple[str, str], Mapping[str, PriceObservation]],
    national_cash_by_cpt: Mapping[str, float],
) -> dict[str, Any] | None:
    priced_ver_ids: set[str] = set()
    procedures_covered = 0
    observation_count = 0
    cash_index_ratios: list[float] = []
    paired_ratios: list[float] = []
    ratio_ver_ids: set[str] = set()
    beats_ver_ids: set[str] = set()
    cash_beats_sum = 0.0
    cash_pairs = 0
    cash_median_by_cpt: dict[str, float | None] = {}
    for proc in CURATED_SHOPPABLE_PROCEDURES:
        ver_map = obs_by_code.get((proc.code_type, proc.code), {})
        matched_pairs = [(vid, ver_map[vid]) for vid in state_ver_ids if vid in ver_map]
        if not matched_pairs:
            continue
        procedures_covered += 1
        observation_count += len(matched_pairs)
        priced_ver_ids.update(vid for vid, _obs in matched_pairs)
        stats_by_field = summarize_price_observations([obs for _vid, obs in matched_pairs])
        cash_beats_sum += stats_by_field["cash_beats_max_sum"]
        cash_pairs += stats_by_field["cash_vs_max_pair_count"]
        _record_paired_observations(matched_pairs, paired_ratios, ratio_ver_ids, beats_ver_ids)
        if len(matched_pairs) >= MIN_STATE_HOSPITALS_PRICED:
            cash_median_by_cpt[proc.code] = stats_by_field["cash_median"]
            nat_cash = national_cash_by_cpt.get(proc.code)
            if nat_cash and stats_by_field["cash_median"] is not None:
                cash_index_ratios.append((stats_by_field["cash_median"] / nat_cash) * 100.0)
    if not priced_ver_ids:
        return None
    median_ratio = (
        round_metric(linear_quantile(sorted(paired_ratios), 0.5), 2)
        if len(ratio_ver_ids) >= MIN_PAIRED_HOSPITALS
        else None
    )
    beats_share = (
        round_metric(cash_beats_sum / cash_pairs, 4)
        if len(beats_ver_ids) >= MIN_PAIRED_HOSPITALS and cash_pairs > 0
        else None
    )
    return {
        "state": state_code,
        "hospitals_priced": len(priced_ver_ids),
        "procedures_covered": procedures_covered,
        "observations": observation_count,
        "cash_price_index": round_metric(linear_quantile(sorted(cash_index_ratios), 0.5), 1),
        "median_gross_to_cash_ratio": median_ratio,
        "cash_beats_max_share": beats_share,
        "brain_mri_cash": cash_median_by_cpt.get("70553"),
        "ed_level4_cash": cash_median_by_cpt.get("99284"),
        "colonoscopy_cash": cash_median_by_cpt.get("45378"),
    }


def _benchmark_single_procedure(
    proc: ShoppableProcedure,
    ver_map: Mapping[str, PriceObservation],
    state_versions_by_code: Mapping[str, set[str]],
) -> tuple[dict[str, Any], list[dict[str, Any]], Mapping[str, Any]]:
    national_stats_by_field = summarize_price_observations(list(ver_map.values()))
    states_with_proc = 0
    per_state_entries: list[dict[str, Any]] = []
    for state_code in sorted(state_versions_by_code):
        state_obs = [ver_map[vid] for vid in state_versions_by_code[state_code] if vid in ver_map]
        if not state_obs:
            continue
        states_with_proc += 1
        if len(state_obs) >= MIN_STATE_HOSPITALS_PRICED:
            state_stats_by_field = summarize_price_observations(state_obs)
            per_state_entries.append(
                {
                    "state": state_code,
                    "hospitals_priced": state_stats_by_field["hospitals_priced"],
                    "cash_median": state_stats_by_field["cash_median"],
                    "min_negotiated_median": state_stats_by_field["min_negotiated_median"],
                    "max_negotiated_median": state_stats_by_field["max_negotiated_median"],
                }
            )
    proc_entry_by_field = {
        "code_type": proc.code_type,
        "code": proc.code,
        "name": proc.name,
        "category": proc.category,
        "hospitals_priced": national_stats_by_field["hospitals_priced"],
        "states_covered": states_with_proc,
        "gross_median": national_stats_by_field["gross_median"],
        "cash_median": national_stats_by_field["cash_median"],
        "cash_p10": national_stats_by_field["cash_p10"],
        "cash_p90": national_stats_by_field["cash_p90"],
        "p90_to_p10_spread": national_stats_by_field["p90_to_p10_spread"],
        "min_negotiated_median": national_stats_by_field["min_negotiated_median"],
        "max_negotiated_median": national_stats_by_field["max_negotiated_median"],
        "gross_to_cash_ratio": national_stats_by_field["gross_to_cash_ratio"],
        "cash_beats_max_share": national_stats_by_field["cash_beats_max_share"],
    }
    return proc_entry_by_field, per_state_entries, national_stats_by_field


def _benchmarks_summary_section(
    hospital_counts: tuple[int, int],
    state_count: int,
    procedure_entries: Sequence[Mapping[str, Any]],
    total_observations: int,
    markup_tuple: tuple[Sequence[float], int],
    cash_beats_tuple: tuple[float, int, int],
) -> dict[str, Any]:
    distinct_mrf_count, canonical_hospital_count = hospital_counts
    pooled_markups, markup_hospital_count = markup_tuple
    cash_beats_sum, cash_pairs, beats_hospital_count = cash_beats_tuple
    spread_candidates = [
        (entry["p90_to_p10_spread"], entry["code"])
        for entry in procedure_entries
        if entry["p90_to_p10_spread"] is not None
    ]
    max_spread, max_spread_cpt = max(spread_candidates, key=lambda pair: pair[0]) if spread_candidates else (None, None)
    median_markup = (
        round_metric(linear_quantile(sorted(pooled_markups), 0.5), 2)
        if markup_hospital_count >= MIN_PAIRED_HOSPITALS and pooled_markups
        else None
    )
    overall_beats = (
        round_metric(cash_beats_sum / cash_pairs, 4)
        if beats_hospital_count >= MIN_PAIRED_HOSPITALS and cash_pairs > 0
        else None
    )
    return {
        "hospitals_evaluated": distinct_mrf_count,
        "canonical_hospitals": canonical_hospital_count,
        "states_covered": state_count,
        "procedures_benchmarked": len(procedure_entries),
        "total_observations": total_observations,
        "median_gross_to_cash_markup": median_markup,
        "overall_cash_beats_max_share": overall_beats,
        "max_p90_to_p10_spread": max_spread,
        "max_spread_cpt": max_spread_cpt,
    }


def assemble_benchmarks_report(
    profiles: Sequence[HospitalGeoProfile],
    obs_by_code: Mapping[tuple[str, str], Mapping[str, PriceObservation]],
    *,
    source_epoch: str,
    computed_at: str,
) -> tuple[dict[str, Any], dict[str, float]]:
    """Assemble the locked benchmarks_v1 report and national cash medians by CPT."""
    state_versions_by_code = _versions_by_state(profiles)
    procedure_entries: list[dict[str, Any]] = []
    state_by_procedure: dict[str, list[dict[str, Any]]] = {}
    national_cash_by_cpt: dict[str, float] = {}
    pooled_markups: list[float] = []
    markup_ver_ids: set[str] = set()
    beats_ver_ids: set[str] = set()
    total_observations = 0
    total_cash_beats_sum = 0.0
    total_cash_pairs = 0
    for proc in CURATED_SHOPPABLE_PROCEDURES:
        ver_map = obs_by_code.get((proc.code_type, proc.code), {})
        if not ver_map:
            continue
        proc_entry_by_field, per_state_entries, nat_stats_by_field = _benchmark_single_procedure(
            proc, ver_map, state_versions_by_code
        )
        procedure_entries.append(proc_entry_by_field)
        state_by_procedure[proc.code] = per_state_entries
        total_observations += nat_stats_by_field["hospitals_priced"]
        total_cash_beats_sum += nat_stats_by_field["cash_beats_max_sum"]
        total_cash_pairs += nat_stats_by_field["cash_vs_max_pair_count"]
        _record_paired_observations(list(ver_map.items()), pooled_markups, markup_ver_ids, beats_ver_ids)
        if nat_stats_by_field["cash_median"] and nat_stats_by_field["cash_median"] > 0:
            national_cash_by_cpt[proc.code] = nat_stats_by_field["cash_median"]

    state_entries = _build_state_benchmark_entries(state_versions_by_code, obs_by_code, national_cash_by_cpt)
    summary_by_field = _benchmarks_summary_section(
        (len({profile.version_id for profile in profiles}), len({profile.hospital_id for profile in profiles})),
        len(state_entries),
        procedure_entries,
        total_observations,
        (pooled_markups, len(markup_ver_ids)),
        (total_cash_beats_sum, total_cash_pairs, len(beats_ver_ids)),
    )
    report_by_field = {
        "schema_version": 1,
        "materialized": True,
        "source_epoch": source_epoch,
        "computed_at": computed_at,
        "summary": summary_by_field,
        "procedures": procedure_entries,
        "states": state_entries,
        "state_by_procedure": state_by_procedure,
    }
    return report_by_field, national_cash_by_cpt


def _metro_procedure_entry(
    metro: Any,
    proc: ShoppableProcedure,
    stats_by_field: Mapping[str, Any],
) -> dict[str, Any]:
    return {
        "cbsa_code": metro.cbsa_code,
        "metro_name": metro.metro_name,
        "primary_state": metro.primary_state,
        "code_type": proc.code_type,
        "code": proc.code,
        "name": proc.name,
        "category": proc.category,
        "hospitals_priced": stats_by_field["hospitals_priced"],
        "cash_p10": stats_by_field["cash_p10"],
        "cash_median": stats_by_field["cash_median"],
        "cash_p90": stats_by_field["cash_p90"],
        "p90_to_p10_spread": stats_by_field["p90_to_p10_spread"],
        "gross_median": stats_by_field["gross_median"],
        "min_negotiated_median": stats_by_field["min_negotiated_median"],
        "max_negotiated_median": stats_by_field["max_negotiated_median"],
    }


def _metro_dispersion_slice(
    cbsa_code: str,
    metro_ver_ids: set[str],
    obs_by_code: Mapping[tuple[str, str], Mapping[str, PriceObservation]],
    national_cash_by_cpt: Mapping[str, float],
) -> tuple[dict[str, Any] | None, list[dict[str, Any]], set[str]]:
    metro = METRO_BY_CBSA[cbsa_code]
    priced_versions: set[str] = set()
    metro_proc_entries: list[dict[str, Any]] = []
    metro_index_ratios: list[float] = []
    mri_stats_by_field: Mapping[str, Any] = {}
    for proc in CURATED_SHOPPABLE_PROCEDURES:
        ver_map = obs_by_code.get((proc.code_type, proc.code), {})
        matched_vids = [vid for vid in metro_ver_ids if vid in ver_map]
        if not matched_vids:
            continue
        priced_versions.update(matched_vids)
        if len(matched_vids) < MIN_METRO_HOSPITALS_PRICED:
            continue
        stats_by_field = summarize_price_observations([ver_map[vid] for vid in matched_vids])
        nat_cash = national_cash_by_cpt.get(proc.code)
        if nat_cash and stats_by_field["cash_median"] is not None:
            metro_index_ratios.append((stats_by_field["cash_median"] / nat_cash) * 100.0)
        if proc.code == "70553":
            mri_stats_by_field = stats_by_field
        metro_proc_entries.append(_metro_procedure_entry(metro, proc, stats_by_field))
    if not priced_versions:
        return None, [], priced_versions
    spread_pairs = [
        (entry["p90_to_p10_spread"], entry["code"])
        for entry in metro_proc_entries
        if entry["p90_to_p10_spread"] is not None
    ]
    metro_spreads = sorted(pair[0] for pair in spread_pairs)
    max_spread, max_cpt = max(spread_pairs, key=lambda pair: pair[0]) if spread_pairs else (None, None)
    metro_entry_by_field = {
        "cbsa_code": metro.cbsa_code,
        "metro_name": metro.metro_name,
        "short_name": metro.short_name,
        "primary_state": metro.primary_state,
        "states": list(metro.states),
        "hospitals_priced": len(priced_versions),
        "procedures_covered": len(metro_proc_entries),
        "median_p90_to_p10_spread": round_metric(linear_quantile(metro_spreads, 0.5), 2),
        "max_p90_to_p10_spread": max_spread,
        "max_spread_cpt": max_cpt,
        "composite_cash_index": round_metric(linear_quantile(sorted(metro_index_ratios), 0.5), 1),
        "brain_mri_p10": mri_stats_by_field.get("cash_p10"),
        "brain_mri_median": mri_stats_by_field.get("cash_median"),
        "brain_mri_p90": mri_stats_by_field.get("cash_p90"),
        "brain_mri_spread": mri_stats_by_field.get("p90_to_p10_spread"),
    }
    return metro_entry_by_field, metro_proc_entries, priced_versions


def _canonical_metro_hospital_count(
    profiles: Sequence[HospitalGeoProfile],
    priced_cbsa_versions: set[tuple[str, str]],
) -> int:
    """Count distinct canonical hospital_ids whose (cbsa, version_id) entered priced metros."""
    return len(
        {
            profile.hospital_id
            for profile in profiles
            if profile.cbsa_code is not None and (profile.cbsa_code, profile.version_id) in priced_cbsa_versions
        }
    )


def assemble_metro_dispersion_report(
    profiles: Sequence[HospitalGeoProfile],
    obs_by_code: Mapping[tuple[str, str], Mapping[str, PriceObservation]],
    national_cash_by_cpt: Mapping[str, float],
    *,
    source_epoch: str,
    computed_at: str,
) -> dict[str, Any]:
    """Assemble the locked metro_dispersion_v1 report across the Top 25 U.S. CBSAs."""
    versions_by_cbsa = _versions_by_cbsa(profiles)
    metro_entries: list[dict[str, Any]] = []
    metro_procedure_entries: list[dict[str, Any]] = []
    hospitals_in_metros_set: set[str] = set()
    priced_cbsa_versions: set[tuple[str, str]] = set()
    for cbsa_code, metro_ver_ids in sorted(versions_by_cbsa.items()):
        metro_entry_by_field, proc_entries, priced_versions = _metro_dispersion_slice(
            cbsa_code, metro_ver_ids, obs_by_code, national_cash_by_cpt
        )
        if metro_entry_by_field is None:
            continue
        metro_entries.append(metro_entry_by_field)
        metro_procedure_entries.extend(proc_entries)
        hospitals_in_metros_set.update(priced_versions)
        priced_cbsa_versions.update((cbsa_code, version_id) for version_id in priced_versions)

    metro_entries.sort(key=lambda entry: (-entry["hospitals_priced"], entry["cbsa_code"]))
    spread_entries = [
        (entry["p90_to_p10_spread"], entry["metro_name"], entry["code"])
        for entry in metro_procedure_entries
        if entry["p90_to_p10_spread"] is not None
    ]
    all_spreads = sorted(triple[0] for triple in spread_entries)
    max_spread, max_metro, max_cpt = (
        max(spread_entries, key=lambda triple: triple[0]) if spread_entries else (None, None, None)
    )
    return {
        "schema_version": 1,
        "materialized": True,
        "source_epoch": source_epoch,
        "computed_at": computed_at,
        "summary": {
            "metros_covered": len(metro_entries),
            "hospitals_in_metros": len(hospitals_in_metros_set),
            "canonical_hospitals_in_metros": _canonical_metro_hospital_count(profiles, priced_cbsa_versions),
            "procedures_benchmarked": len({entry["code"] for entry in metro_procedure_entries}),
            "metro_procedure_pairs": len(metro_procedure_entries),
            "median_within_metro_spread": round_metric(linear_quantile(all_spreads, 0.5), 2),
            "max_within_metro_spread": max_spread,
            "max_spread_metro": max_metro,
            "max_spread_cpt": max_cpt,
        },
        "metros": metro_entries,
        "metro_procedures": metro_procedure_entries,
    }


def _procedure_summary_entry(
    code_type: str,
    code: str,
    scope_type: str,
    scope_code: str,
    stats_by_field: Mapping[str, Any],
    source_epoch: str,
) -> dict[str, Any]:
    return {
        "code_type": code_type,
        "code": code,
        "scope_type": scope_type,
        "scope_code": scope_code,
        "hospitals_priced": stats_by_field["hospitals_priced"],
        "gross_median": stats_by_field["gross_median"],
        "gross_p10": stats_by_field["gross_p10"],
        "gross_p90": stats_by_field["gross_p90"],
        "cash_median": stats_by_field["cash_median"],
        "cash_p10": stats_by_field["cash_p10"],
        "cash_p90": stats_by_field["cash_p90"],
        "min_negotiated_median": stats_by_field["min_negotiated_median"],
        "max_negotiated_median": stats_by_field["max_negotiated_median"],
        "cash_beats_max_share": stats_by_field["cash_beats_max_share"],
        "gross_to_cash_ratio": stats_by_field["gross_to_cash_ratio"],
        "source_epoch": source_epoch,
    }


def assemble_procedure_summaries(
    profiles: Sequence[HospitalGeoProfile],
    obs_by_code: Mapping[tuple[str, str], Mapping[str, PriceObservation]],
    *,
    source_epoch: str,
) -> list[dict[str, Any]]:
    """Build national (US) and state (>=3 hospitals) procedure summary rows."""
    state_versions_by_code = _versions_by_state(profiles)
    summary_rows: list[dict[str, Any]] = []
    for code_type, code in sorted(obs_by_code):
        ver_map = obs_by_code[(code_type, code)]
        if not ver_map:
            continue
        national_stats_by_field = summarize_price_observations(list(ver_map.values()))
        summary_rows.append(
            _procedure_summary_entry(code_type, code, "national", "US", national_stats_by_field, source_epoch)
        )
        for state_code in sorted(state_versions_by_code):
            state_obs = [ver_map[vid] for vid in state_versions_by_code[state_code] if vid in ver_map]
            if len(state_obs) < MIN_STATE_HOSPITALS_PRICED:
                continue
            state_stats_by_field = summarize_price_observations(state_obs)
            summary_rows.append(
                _procedure_summary_entry(code_type, code, "state", state_code, state_stats_by_field, source_epoch)
            )
    return summary_rows
