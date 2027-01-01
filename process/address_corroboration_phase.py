# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Stage orchestration for V5 cross-payer address corroboration and evidence shards."""

from __future__ import annotations

import asyncio
import json
import logging
import math
import re
import time
from collections.abc import Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from functools import partial
from typing import Any

from db.plan_release_storage import storage_identifier, storage_relation
from process import address_corroboration_deferred_apply as deferred_apply
from process import address_corroboration_partial as partial_pairs
from process import address_corroboration_rust_runner as payer_corroboration_rust
from process import address_corroboration_scoring as payer_corroboration
from process import entity_address_batch as address_batches
from process import entity_address_candidate_preparation as candidate_preparation
from process import entity_address_geo_rewrite as geo_rewrite
from process import entity_address_ordinary_preparation as ordinary_preparation
from process import entity_address_preparation_admission as preparation_admission
from process import provider_directory_generic_source_policy as source_policy
from process import provider_directory_named_edition as named_source_editions

logger = logging.getLogger(__name__)
DEFAULT_PAYER_CORROBORATION_ENABLED = True


@dataclass(frozen=True)
class PayerCorroborationCallbacks:
    """Host helpers supplied by ``entity_address_unified`` for stage execution."""

    is_env_enabled: Callable[[str, bool], bool]
    env_int: Callable[..., int]
    has_table: Callable[[str, str], Awaitable[bool]]
    has_table_column: Callable[[str, str, str], Awaitable[bool]]
    run_sql_phase: Callable[..., Awaitable[int | None]]
    record_phase_timing: Callable[[dict[str, Any], str, float, int | None], None]
    default_evidence_shards: int
    default_evidence_concurrency: int
    database: Any

    @classmethod
    def from_native(cls, native):
        """Bind progress, query execution and writer selection to the same host."""
        return cls(
            is_env_enabled=native._is_env_enabled,
            env_int=native._env_int,
            has_table=native._has_table,
            has_table_column=native._has_table_column,
            run_sql_phase=native._run_sql_phase,
            record_phase_timing=native._record_phase_timing,
            default_evidence_shards=native.DEFAULT_EVIDENCE_SHARDS,
            default_evidence_concurrency=native.DEFAULT_EVIDENCE_CONCURRENCY,
            database=native.db,
        )


@dataclass(frozen=True)
class PayerCorroborationRequest:
    """Target schema, stage table, and run metadata for corroboration scoring."""

    db_schema: str
    stage_table: str
    available_by_name: dict[str, bool]
    affected_group_table: str | None
    context_by_key: dict[str, Any]
    run_id: str | None
    named_editions: tuple[Any, ...] | None = None


@dataclass(frozen=True)
class _CorroborationAvailability:
    has_overlay: bool
    has_source: bool
    has_dataset: bool
    has_archive: bool
    has_mrf_evidence: bool
    has_mrf_year: bool
    has_registry: bool
    has_hospital: bool
    overlay_physical: str
    archive_physical: str
    has_overlay_premise: bool
    has_overlay_published_at: bool
    has_dataset_acquisition_root: bool
    has_eligible_col: bool
    source_stats_exists: bool
    has_source_stats_table: bool
    has_source_stats_v8_cols: bool
    has_source_stats_version_col: bool
    has_source_stats_pq_cols: bool
    has_global_logit_col: bool
    has_building_key_col: bool
    has_entity_subtype_col: bool
    has_stage_second_line_col: bool
    has_overlay_second_line_col: bool
    has_mrf_second_line_col: bool
    has_hospital_second_line_col: bool
    has_npi_registry_dates: bool
    has_addr_canon_function: bool
    has_npi_taxonomy_table: bool = False
    has_first_party_operator_col: bool = False
    has_source_stats_avg_other_col: bool = False
    captive_buildings_exists: bool = False
    has_captive_buildings_table: bool = False
    has_overlay_telehealth_only_col: bool = False
    has_stage_telehealth_only_col: bool = False
    has_payer_logits_col: bool = False
    named_dataset_headers: tuple[payer_corroboration.EndpointDatasetHeader, ...] = ()


@dataclass(frozen=True)
class _CorroborationRuntime:
    shards: int
    concurrency: int
    is_unlogged: bool
    corrob_table: str
    alias_table: str


def _evidence_keyed_cte_sql(db_schema: str, evidence_table: str, evidence_shard: int) -> str:
    return f"""
    WITH keyed AS MATERIALIZED (
        SELECT
            location_key,
            entity_type,
            entity_id,
            address_key,
            street_key,
            city_key,
            state_key,
            zip_key,
            country_key,
            address_sources,
            source_record_ids,
            is_mail_type,
            telehealth_vote
          FROM {db_schema}.{evidence_table}
         WHERE evidence_shard = {int(evidence_shard)}
    ),"""


def _evidence_sources_cte_sql() -> str:
    return """
    source_evidence AS (
        SELECT
            k.entity_type,
            k.entity_id,
            k.address_key,
            k.street_key,
            k.city_key,
            k.state_key,
            k.zip_key,
            k.country_key,
            ARRAY_REMOVE(ARRAY_AGG(DISTINCT src.src ORDER BY src.src) FILTER (WHERE NOT k.is_mail_type), NULL)::varchar[] AS evidence_sources,
            COALESCE(BOOL_AND(k.telehealth_vote), false)::boolean AS evidence_telehealth_only
          FROM keyed AS k
          LEFT JOIN LATERAL unnest(COALESCE(k.address_sources, ARRAY[]::varchar[])) AS src(src) ON TRUE
         GROUP BY
            k.entity_type,
            k.entity_id,
            k.address_key,
            k.street_key,
            k.city_key,
            k.state_key,
            k.zip_key,
            k.country_key
    ),"""


def _evidence_records_cte_sql() -> str:
    return """
    record_evidence AS (
        SELECT
            k.entity_type,
            k.entity_id,
            k.address_key,
            k.street_key,
            k.city_key,
            k.state_key,
            k.zip_key,
            k.country_key,
            ARRAY_REMOVE(ARRAY_AGG(DISTINCT rid.rid ORDER BY rid.rid) FILTER (WHERE NOT k.is_mail_type), NULL)::varchar[] AS evidence_record_ids
          FROM keyed AS k
          LEFT JOIN LATERAL unnest(COALESCE(k.source_record_ids, ARRAY[]::varchar[])) AS rid(rid) ON TRUE
         GROUP BY
            k.entity_type,
            k.entity_id,
            k.address_key,
            k.street_key,
            k.city_key,
            k.state_key,
            k.zip_key,
            k.country_key
    )"""


def _evidence_update_sql(db_schema: str, evidence_table: str) -> str:
    return f"""
    UPDATE {db_schema}.{evidence_table} AS e
       SET evidence_sources = COALESCE(se.evidence_sources, ARRAY[]::varchar[]),
           evidence_record_ids = COALESCE(re.evidence_record_ids, ARRAY[]::varchar[]),
           evidence_telehealth_only = COALESCE(se.evidence_telehealth_only, false)
      FROM source_evidence AS se
      LEFT JOIN record_evidence AS re
        ON re.entity_type = se.entity_type
       AND re.entity_id = se.entity_id
       AND re.address_key IS NOT DISTINCT FROM se.address_key
       AND re.street_key IS NOT DISTINCT FROM se.street_key
       AND re.city_key IS NOT DISTINCT FROM se.city_key
       AND re.state_key IS NOT DISTINCT FROM se.state_key
       AND re.zip_key IS NOT DISTINCT FROM se.zip_key
       AND re.country_key IS NOT DISTINCT FROM se.country_key
      JOIN keyed AS k
        ON se.entity_type = k.entity_type
       AND se.entity_id = k.entity_id
       AND se.address_key IS NOT DISTINCT FROM k.address_key
       AND se.street_key IS NOT DISTINCT FROM k.street_key
       AND se.city_key IS NOT DISTINCT FROM k.city_key
       AND se.state_key IS NOT DISTINCT FROM k.state_key
       AND se.zip_key IS NOT DISTINCT FROM k.zip_key
       AND se.country_key IS NOT DISTINCT FROM k.country_key
     WHERE e.location_key = k.location_key;
    """


def build_evidence_shard_sql(db_schema: str, evidence_table: str, evidence_shard: int) -> str:
    """Build SQL that aggregates one multi-source address evidence shard."""
    return "".join(
        (
            _evidence_keyed_cte_sql(db_schema, evidence_table, evidence_shard),
            _evidence_sources_cte_sql(),
            _evidence_records_cte_sql(),
            _evidence_update_sql(db_schema, evidence_table),
        )
    )


async def _is_table_readable(
    db_schema: str,
    table_name: str,
    callbacks: PayerCorroborationCallbacks,
    *,
    is_literal: bool = True,
) -> bool:
    """Verify table existence and SELECT privilege when running under an admitted restricted role."""
    if preparation_admission._ADMISSION.get() is None:
        return await callbacks.has_table(db_schema, table_name)

    physical = table_name if is_literal else candidate_preparation.table_name(table_name)
    return bool(
        await preparation_admission.read_scalar(
            callbacks.database,
            "SELECT CASE WHEN to_regclass(:relation) IS NULL THEN false "
            "ELSE has_table_privilege(current_user, to_regclass(:relation), 'SELECT') END;",
            relation=f'"{db_schema}"."{physical}"',
        )
    )


async def _is_available_readable(
    request: PayerCorroborationRequest,
    logical_name: str,
    physical_name: str,
    callbacks: PayerCorroborationCallbacks,
) -> bool:
    if not request.available_by_name.get(logical_name):
        return False
    return preparation_admission._ADMISSION.get() is None or await _is_table_readable(
        request.db_schema, physical_name, callbacks, is_literal=True
    )


async def _has_registry_tables(has_mrf_evidence: bool, db_schema: str, callbacks: PayerCorroborationCallbacks) -> bool:
    return (
        has_mrf_evidence
        and await _is_table_readable(db_schema, "company_registry", callbacks)
        and await _is_table_readable(db_schema, "company_group_registry", callbacks)
        and await _is_table_readable(db_schema, "registry_company_group_assertion", callbacks)
        and await _is_table_readable(db_schema, "registry_issuer_company_assertion", callbacks)
    )


async def _has_v8_stats_columns(has_stats_table: bool, db_schema: str, callbacks: PayerCorroborationCallbacks) -> bool:
    return (
        has_stats_table
        and await callbacks.has_table_column(db_schema, "address_corroboration_source_stats", "canonical_parent_key")
        and await callbacks.has_table_column(db_schema, "address_corroboration_source_stats", "covered_states")
        and await callbacks.has_table_column(db_schema, "address_corroboration_source_stats", "high_rho_peers")
    )


async def _relation_exists_and_readable(
    db_schema: str,
    table_name: str,
    callbacks: PayerCorroborationCallbacks,
) -> tuple[bool, bool]:
    """Return ``(exists, readable)`` distinguishing absent relations from denied SELECT."""
    relation = f'"{db_schema}"."{table_name}"'
    probe_sql = (
        "SELECT CASE WHEN to_regclass(:relation) IS NULL THEN 'missing' "
        "WHEN has_table_privilege(current_user, to_regclass(:relation), 'SELECT') THEN 'readable' "
        "ELSE 'unreadable' END;"
    )
    state: Any = None
    if preparation_admission._ADMISSION.get() is not None:
        state = await preparation_admission.read_scalar(callbacks.database, probe_sql, relation=relation)
    elif callable(getattr(callbacks.database, "scalar", None)):
        state = await callbacks.database.scalar(probe_sql, relation=relation)
    if state in ("missing", "readable", "unreadable"):
        return state != "missing", state == "readable"
    exists = await callbacks.has_table(db_schema, table_name)
    return exists, exists


async def _has_stale_source_stats_version(db_schema: str, callbacks: PayerCorroborationCallbacks) -> bool:
    """Return True when published stats contain any NULL or mismatched scoring version."""
    stale_sql = (
        f'SELECT EXISTS (SELECT 1 FROM "{db_schema}".address_corroboration_source_stats '
        "WHERE scoring_version IS DISTINCT FROM :scoring_version);"
    )
    params_by_name = {"scoring_version": payer_corroboration.SCORING_VERSION}
    if preparation_admission._ADMISSION.get() is not None:
        return bool(await preparation_admission.read_scalar(callbacks.database, stale_sql, **params_by_name))
    if not callable(getattr(callbacks.database, "scalar", None)):
        return False
    return bool(await callbacks.database.scalar(stale_sql, **params_by_name))


def _source_stats_snapshot_agg_expr(db_schema: str, availability: _CorroborationAvailability) -> str:
    has_v8 = getattr(availability, "has_source_stats_v8_cols", False)
    has_ver = getattr(availability, "has_source_stats_version_col", False)
    has_pq = getattr(availability, "has_source_stats_pq_cols", False)
    has_avg_other = getattr(availability, "has_source_stats_avg_other_col", False)
    n_npis_expr = "n_npis" if has_v8 else "NULL::bigint"
    p_expr = "sensitivity_p" if has_pq else "NULL::real"
    q_expr = "false_positive_q" if has_pq else "NULL::real"
    ver_expr = "scoring_version" if has_ver else "NULL::smallint"
    canon_expr = "canonical_parent_key" if has_v8 else "NULL::varchar(128)"
    cov_expr = "covered_states::text" if has_v8 else "NULL::text"
    rho_expr = "high_rho_peers" if has_v8 else "NULL::jsonb"
    avg_other_expr = "source_avg_other_families" if has_avg_other else "NULL::real"
    return (
        "SELECT COALESCE(jsonb_agg(jsonb_build_object("
        "'channel', channel, 'parent_key', parent_key, "
        f"'n_npis', {n_npis_expr}, 'llr_pos', llr_pos, 'llr_neg', llr_neg, "
        f"'sensitivity_p', {p_expr}, 'false_positive_q', {q_expr}, "
        f"'scoring_version', {ver_expr}, 'canonical_parent_key', {canon_expr}, "
        f"'covered_states', {cov_expr}, 'high_rho_peers', {rho_expr}, "
        f"'source_avg_other_families', {avg_other_expr}"
        ") ORDER BY channel, parent_key), '[]'::jsonb) "
        f'FROM "{db_schema}".address_corroboration_source_stats'
    )


def _captive_buildings_snapshot_agg_expr(db_schema: str) -> str:
    version = int(payer_corroboration.SCORING_VERSION)
    return (
        "SELECT COALESCE(jsonb_agg(jsonb_build_object("
        "'scoring_version', scoring_version, 'building_key', building_key, "
        "'family_key', family_key, 'state_code', state_code, "
        "'n_family_npis', n_family_npis, 'n_solo_npis', n_solo_npis, "
        "'avg_other_families', avg_other_families, 'n_anchored', n_anchored, "
        "'enrichment_ratio', enrichment_ratio, 'kappa_bldg', kappa_bldg"
        ") ORDER BY building_key, family_key), '[]'::jsonb) "
        f'FROM "{db_schema}".address_corroboration_captive_buildings '
        f"WHERE scoring_version = {version}"
    )


def _source_stats_snapshot_sql(db_schema: str, availability: _CorroborationAvailability) -> str:
    """Build one MVCC snapshot query exporting ``address_corroboration_source_stats`` as JSON text."""
    return f"SELECT ({_source_stats_snapshot_agg_expr(db_schema, availability)})::text;"


def _combined_calibration_snapshot_sql(db_schema: str, availability: _CorroborationAvailability) -> str:
    """Export source_stats and captive_buildings under one single MVCC snapshot query."""
    stats_expr = (
        f"({_source_stats_snapshot_agg_expr(db_schema, availability)})"
        if availability.has_source_stats_table
        else "NULL::jsonb"
    )
    captive_expr = (
        f"({_captive_buildings_snapshot_agg_expr(db_schema)})"
        if getattr(availability, "has_captive_buildings_table", False)
        else "NULL::jsonb"
    )
    return f"SELECT jsonb_build_object('stats', {stats_expr}, 'captive', {captive_expr})::text;"


_STATE_CODE_RE = re.compile(r"^[A-Z]{2}$")


def _validate_covered_states_value(covered_states: Any, parent_key: str) -> None:
    """Validate optional PostgreSQL text-array or JSON-list state codes."""
    if covered_states is None:
        return
    if isinstance(covered_states, str):
        if not (covered_states.startswith("{") and covered_states.endswith("}")):
            raise RuntimeError(f"Invalid covered_states array literal {covered_states!r} for {parent_key!r}.")
        inner = covered_states[1:-1]
        tokens = (
            []
            if not inner
            else [tok[1:-1] if len(tok) >= 2 and tok[0] == '"' and tok[-1] == '"' else tok for tok in inner.split(",")]
        )
    elif isinstance(covered_states, list):
        tokens = covered_states
    else:
        raise RuntimeError(f"Invalid covered_states value {covered_states!r} for {parent_key!r}.")
    for token in tokens:
        if not isinstance(token, str) or not _STATE_CODE_RE.fullmatch(token):
            raise RuntimeError(f"Invalid covered_states element {token!r} for {parent_key!r}.")


def _validate_numeric_stat_fields(entry: dict[str, Any], parent_key: str, *, is_root: bool) -> None:
    """Validate finiteness, required root numerics, and sign/probability bounds on calibration columns."""
    n_npis = entry.get("n_npis")
    if is_root and n_npis is None:
        raise RuntimeError(f"Missing n_npis for root {parent_key!r} in calibration snapshot.")
    if n_npis is not None and (isinstance(n_npis, bool) or not isinstance(n_npis, int) or n_npis < 0):
        raise RuntimeError(f"Invalid n_npis {n_npis!r} for {parent_key!r} in calibration snapshot.")
    for field_name in ("llr_pos", "llr_neg", "sensitivity_p", "false_positive_q"):
        val = entry.get(field_name)
        if val is None:
            if is_root and field_name in ("llr_pos", "llr_neg"):
                raise RuntimeError(f"Missing {field_name} for root {parent_key!r} in calibration snapshot.")
            continue
        if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(float(val)):
            raise RuntimeError(f"Invalid non-finite {field_name} {val!r} for {parent_key!r} in calibration snapshot.")
    if entry.get("llr_pos") is not None and float(entry["llr_pos"]) < 0.0:
        raise RuntimeError(f"Negative llr_pos {entry['llr_pos']!r} for {parent_key!r} in calibration snapshot.")
    if entry.get("llr_neg") is not None and float(entry["llr_neg"]) > 0.0:
        raise RuntimeError(f"Positive llr_neg {entry['llr_neg']!r} for {parent_key!r} in calibration snapshot.")
    for prob_field in ("sensitivity_p", "false_positive_q"):
        prob_val = entry.get(prob_field)
        if prob_val is not None and not (0.0 <= float(prob_val) <= 1.0):
            raise RuntimeError(f"Out-of-range {prob_field} {prob_val!r} for {parent_key!r} in calibration snapshot.")
    avg_other = entry.get("source_avg_other_families")
    if avg_other is not None:
        if (
            isinstance(avg_other, bool)
            or not isinstance(avg_other, (int, float))
            or not math.isfinite(float(avg_other))
            or float(avg_other) < 0.0
        ):
            raise RuntimeError(
                f"Invalid source_avg_other_families {avg_other!r} for {parent_key!r} in calibration snapshot."
            )


def _validate_stat_entry_and_collect_roots(
    db_schema: str,
    stat_entries: list[dict[str, Any]],
) -> tuple[set[tuple[str, str]], dict[str, str]]:
    """Validate per-row calibration metadata and collect root keys and echo families."""
    seen_keys: set[tuple[str, str]] = set()
    root_keys: set[tuple[str, str]] = set()
    root_family_by_parent: dict[str, str] = {}
    for entry in stat_entries:
        channel = entry.get("channel")
        parent_key = entry.get("parent_key")
        if channel not in ("f", "m"):
            raise RuntimeError(f"Invalid calibration channel {channel!r} in {db_schema}.")
        if not isinstance(parent_key, str) or not parent_key.strip() or len(parent_key) > 128:
            raise RuntimeError(f"Invalid calibration parent_key {parent_key!r} in {db_schema}.")
        if (channel, parent_key) in seen_keys:
            raise RuntimeError(f"Duplicate calibration entry ({channel!r}, {parent_key!r}) in {db_schema}.")
        seen_keys.add((channel, parent_key))
        peers = entry.get("high_rho_peers")
        family_key = peers.get("_family") if isinstance(peers, dict) else None
        if not isinstance(family_key, str) or not family_key.strip() or len(family_key) > 128:
            raise RuntimeError(
                f"SQL corroboration requires V11 echo-family metadata ('_family') in "
                f'"{db_schema}".address_corroboration_source_stats.high_rho_peers; '
                f"got invalid payload for {parent_key!r}."
            )
        canon = entry.get("canonical_parent_key")
        _validate_numeric_stat_fields(entry, parent_key, is_root=(canon is None))
        _validate_covered_states_value(entry.get("covered_states"), parent_key)
        if canon is None:
            root_keys.add((channel, parent_key))
            existing_fam = root_family_by_parent.get(parent_key)
            if existing_fam is not None and existing_fam != family_key:
                raise RuntimeError(
                    f"Cross-channel _family mismatch for {parent_key!r}: {existing_fam!r} vs {family_key!r}."
                )
            root_family_by_parent[parent_key] = family_key
        elif not isinstance(canon, str) or not canon.strip() or len(canon) > 128 or canon == parent_key:
            raise RuntimeError(f"Invalid canonical_parent_key {canon!r} for {parent_key!r} in {db_schema}.")
    return root_keys, root_family_by_parent


def _validate_source_stats_entries(
    db_schema: str,
    stat_entries: list[dict[str, Any]],
    availability: _CorroborationAvailability,
) -> None:
    """Validate version, clones, states, and V11 echo-family metadata on calibration snapshot rows."""
    version = payer_corroboration.SCORING_VERSION
    has_ver = getattr(availability, "has_source_stats_version_col", False)
    if not has_ver and stat_entries:
        raise RuntimeError(
            f'SQL corroboration requires a versioned "{db_schema}".address_corroboration_source_stats '
            f"table (scoring version {version}); populated unversioned calibration cannot be verified."
        )
    if has_ver and any(entry.get("scoring_version") != version for entry in stat_entries):
        raise RuntimeError(
            f"SQL corroboration requires clean scoring version {version} calibration "
            f'rows in "{db_schema}".address_corroboration_source_stats; run a full entity_address_unified '
            f"build with the compiled Rust scorer to fit and publish scoring version {version} calibration "
            "weights before running SQL or partial corroboration."
        )
    if stat_entries and not getattr(availability, "has_source_stats_v8_cols", False):
        raise RuntimeError(
            f"SQL corroboration requires V11 echo-family metadata columns ('high_rho_peers') on "
            f'"{db_schema}".address_corroboration_source_stats.'
        )
    if stat_entries and version >= 14:
        if not getattr(availability, "has_source_stats_avg_other_col", False):
            raise RuntimeError(
                f"SQL/partial V14 corroboration requires source_avg_other_families on "
                f'"{db_schema}".address_corroboration_source_stats.'
            )
        if not getattr(availability, "has_captive_buildings_table", False):
            raise RuntimeError(
                f'SQL/partial V14 corroboration requires "{db_schema}".address_corroboration_captive_buildings.'
            )
    root_keys, _ = _validate_stat_entry_and_collect_roots(db_schema, stat_entries)
    for entry in stat_entries:
        canon = entry.get("canonical_parent_key")
        if canon is not None and (entry["channel"], canon) not in root_keys:
            raise RuntimeError(
                f"Calibration clone target ({entry['channel']!r}, {canon!r}) for {entry['parent_key']!r} "
                f"is missing or not a root row in {db_schema}."
            )


def _validate_captive_buildings_entries(db_schema: str, captive_entries: list[dict[str, Any]]) -> None:
    """Validate pinned V14 Route B captive-building entries before passing to Rust or SQL."""
    version = payer_corroboration.SCORING_VERSION
    seen_pairs: set[tuple[str, str]] = set()
    for entry in captive_entries:
        if entry.get("scoring_version") != version:
            raise RuntimeError(
                f"Captive building row in {db_schema} has scoring_version {entry.get('scoring_version')!r}, "
                f"expected {version}."
            )
        bldg_key = entry.get("building_key")
        fam_key = entry.get("family_key")
        if (
            not isinstance(bldg_key, str)
            or not bldg_key.strip()
            or len(bldg_key) > 128
            or bldg_key.strip().startswith("uuid:")
        ):
            raise RuntimeError(f"Invalid captive building_key {bldg_key!r} in {db_schema}.")
        if not isinstance(fam_key, str) or not fam_key.strip() or len(fam_key) > 128:
            raise RuntimeError(f"Invalid captive family_key {fam_key!r} in {db_schema}.")
        pair = (bldg_key, fam_key)
        if pair in seen_pairs:
            raise RuntimeError(f"Duplicate captive building entry {pair!r} in {db_schema}.")
        seen_pairs.add(pair)
        kappa = entry.get("kappa_bldg")
        if (
            isinstance(kappa, bool)
            or not isinstance(kappa, (int, float))
            or not math.isfinite(float(kappa))
            or not (0.0 < float(kappa) <= 1.0)
        ):
            raise RuntimeError(f"Invalid captive kappa_bldg {kappa!r} for {pair!r} in {db_schema}.")


async def _load_and_validate_calibration_snapshots(
    db_schema: str,
    availability: _CorroborationAvailability,
    callbacks: PayerCorroborationCallbacks,
) -> tuple[str | None, str | None]:
    """Atomically read and validate source_stats and captive_buildings in ONE MVCC snapshot."""
    if getattr(availability, "source_stats_exists", False) and not availability.has_source_stats_table:
        raise RuntimeError(
            f'SQL corroboration cannot read "{db_schema}".address_corroboration_source_stats; '
            "grant SELECT privilege before running SQL or partial corroboration."
        )
    if getattr(availability, "captive_buildings_exists", False) and not getattr(
        availability, "has_captive_buildings_table", False
    ):
        raise RuntimeError(
            f'SQL corroboration cannot read "{db_schema}".address_corroboration_captive_buildings; '
            "grant SELECT privilege before running SQL or partial corroboration."
        )
    has_stats = availability.has_source_stats_table
    has_captive = getattr(availability, "has_captive_buildings_table", False)
    if not has_stats and not has_captive:
        return None, None
    combined_sql = _combined_calibration_snapshot_sql(db_schema, availability)
    raw_combined = await _read_corrob_scalar(callbacks, combined_sql)
    if isinstance(raw_combined, str):
        parsed_bundle = json.loads(raw_combined)
        stats_entries = parsed_bundle.get("stats")
        captive_entries = parsed_bundle.get("captive")
        stats_json: str | None = None
        captive_json: str | None = None
        if isinstance(stats_entries, list):
            _validate_source_stats_entries(db_schema, stats_entries, availability)
            stats_json = json.dumps(stats_entries, allow_nan=False)
        if isinstance(captive_entries, list):
            _validate_captive_buildings_entries(db_schema, captive_entries)
            captive_json = json.dumps(captive_entries, allow_nan=False)
        return stats_json, captive_json
    stats_fallback = await _load_and_validate_source_stats_snapshot(db_schema, availability, callbacks)
    return stats_fallback, None


async def _load_and_validate_source_stats_snapshot(
    db_schema: str,
    availability: _CorroborationAvailability,
    callbacks: PayerCorroborationCallbacks,
) -> str | None:
    """Atomically read, validate, and pin one calibration snapshot for SQL corroboration."""
    version = payer_corroboration.SCORING_VERSION
    if getattr(availability, "source_stats_exists", False) and not availability.has_source_stats_table:
        raise RuntimeError(
            f'SQL corroboration cannot read "{db_schema}".address_corroboration_source_stats; '
            "grant SELECT privilege before running SQL or partial corroboration."
        )
    if not availability.has_source_stats_table:
        return None
    snapshot_sql = _source_stats_snapshot_sql(db_schema, availability)
    snapshot_payload: Any = None
    if preparation_admission._ADMISSION.get() is not None:
        snapshot_payload = await preparation_admission.read_scalar(callbacks.database, snapshot_sql)
    elif callable(getattr(callbacks.database, "scalar", None)):
        snapshot_payload = await callbacks.database.scalar(snapshot_sql)
    if isinstance(snapshot_payload, str):
        stat_entries = json.loads(snapshot_payload)
        _validate_source_stats_entries(db_schema, stat_entries, availability)
        return json.dumps(stat_entries, allow_nan=False)
    if getattr(availability, "has_source_stats_version_col", False) and await _has_stale_source_stats_version(
        db_schema, callbacks
    ):
        raise RuntimeError(
            f"SQL corroboration requires clean scoring version {version} calibration "
            f'rows in "{db_schema}".address_corroboration_source_stats; run a full entity_address_unified '
            f"build with the compiled Rust scorer to fit and publish scoring version {version} calibration "
            "weights before running SQL or partial corroboration."
        )
    return None


async def _has_npi_registry_dates(db_schema: str, callbacks: PayerCorroborationCallbacks) -> bool:
    """Verify current_user can SELECT ``(npi, last_update_date, certification_date)`` from ``npi``."""
    priv_sql = (
        "SELECT CASE WHEN to_regclass(:relation) IS NULL THEN 'missing' "
        "WHEN (SELECT COUNT(*) = 3 FROM pg_catalog.pg_attribute "
        "       WHERE attrelid = to_regclass(:relation) "
        "         AND attname IN ('npi', 'last_update_date', 'certification_date') "
        "         AND NOT attisdropped) "
        "THEN (CASE WHEN (SELECT bool_and(has_column_privilege(current_user, attrelid, attname, 'SELECT')) "
        "                  FROM pg_catalog.pg_attribute "
        "                 WHERE attrelid = to_regclass(:relation) "
        "                   AND attname IN ('npi', 'last_update_date', 'certification_date') "
        "                   AND NOT attisdropped) "
        "      THEN 'readable' ELSE 'unreadable' END) "
        "ELSE 'missing_columns' END;"
    )
    relation = f'"{db_schema}"."npi"'
    state: Any = None
    if preparation_admission._ADMISSION.get() is not None:
        state = await preparation_admission.read_scalar(callbacks.database, priv_sql, relation=relation)
    elif callable(getattr(callbacks.database, "scalar", None)):
        state = await callbacks.database.scalar(priv_sql, relation=relation)
    if state == "readable":
        return True
    if state == "unreadable":
        raise RuntimeError(
            "V11 payer corroboration cannot read registry dates (npi, last_update_date, certification_date) "
            f'from "{db_schema}".npi; grant SELECT privilege on those columns before running corroboration.'
        )
    if state in ("missing", "missing_columns"):
        return False
    return (
        await callbacks.has_table(db_schema, "npi")
        and await callbacks.has_table_column(db_schema, "npi", "npi")
        and await callbacks.has_table_column(db_schema, "npi", "last_update_date")
        and await callbacks.has_table_column(db_schema, "npi", "certification_date")
    )


async def _has_npi_taxonomy_table(db_schema: str, callbacks: PayerCorroborationCallbacks) -> bool:
    """Verify current_user can SELECT V13 taxonomy/license columns from ``npi_taxonomy``."""
    priv_sql = (
        "SELECT CASE WHEN to_regclass(:relation) IS NULL THEN 'missing' "
        "WHEN (SELECT COUNT(*) = 4 FROM pg_catalog.pg_attribute "
        "       WHERE attrelid = to_regclass(:relation) "
        "         AND attname IN ('npi', 'healthcare_provider_taxonomy_code', "
        "                         'healthcare_provider_primary_taxonomy_switch', "
        "                         'provider_license_number_state_code') "
        "         AND NOT attisdropped) "
        "THEN (CASE WHEN (SELECT bool_and(has_column_privilege(current_user, attrelid, attname, 'SELECT')) "
        "                  FROM pg_catalog.pg_attribute "
        "                 WHERE attrelid = to_regclass(:relation) "
        "                   AND attname IN ('npi', 'healthcare_provider_taxonomy_code', "
        "                                   'healthcare_provider_primary_taxonomy_switch', "
        "                                   'provider_license_number_state_code') "
        "                   AND NOT attisdropped) "
        "      THEN 'readable' ELSE 'unreadable' END) "
        "ELSE 'missing_columns' END;"
    )
    relation = f'"{db_schema}"."npi_taxonomy"'
    state: Any = None
    if preparation_admission._ADMISSION.get() is not None:
        state = await preparation_admission.read_scalar(callbacks.database, priv_sql, relation=relation)
    elif callable(getattr(callbacks.database, "scalar", None)):
        state = await callbacks.database.scalar(priv_sql, relation=relation)
    if state == "readable":
        return True
    if state == "unreadable":
        raise RuntimeError(
            "V13 payer corroboration cannot read taxonomy/license columns from "
            f'"{db_schema}".npi_taxonomy; grant SELECT privilege on those columns before running corroboration.'
        )
    if state in ("missing", "missing_columns"):
        return False
    return (
        await callbacks.has_table(db_schema, "npi_taxonomy")
        and await callbacks.has_table_column(db_schema, "npi_taxonomy", "npi")
        and await callbacks.has_table_column(db_schema, "npi_taxonomy", "healthcare_provider_taxonomy_code")
        and await callbacks.has_table_column(db_schema, "npi_taxonomy", "healthcare_provider_primary_taxonomy_switch")
        and await callbacks.has_table_column(db_schema, "npi_taxonomy", "provider_license_number_state_code")
    )


async def _has_addr_canon_function(db_schema: str, callbacks: PayerCorroborationCallbacks) -> bool:
    street_sig = f'"{db_schema}".addr_street_norm_v1(text,text)'
    unit_sig = f'"{db_schema}".addr_unit_norm_v1(text,text)'
    exists_sql = "SELECT to_regprocedure(:street_sig) IS NOT NULL AND to_regprocedure(:unit_sig) IS NOT NULL;"
    v9_probe_sql = (
        f"SELECT COALESCE(\"{db_schema}\".addr_unit_norm_v1('100 Main St', 'Room 405'), '') = 'rm405' "
        f"AND COALESCE(\"{db_schema}\".addr_unit_norm_v1('100 Main St', 'PMB 18'), '') = 'pmb18' "
        f"AND COALESCE(\"{db_schema}\".addr_unit_norm_v1('100 Main St', 'Building A, Suite 200'), '') = 'bldga~ste200' "
        f"AND COALESCE(\"{db_schema}\".addr_street_norm_v1('Post Office', 'Box #42'), '') = 'pobox42';"
    )
    if preparation_admission._ADMISSION.get() is not None:
        has_sigs = bool(
            await preparation_admission.read_scalar(
                callbacks.database, exists_sql, street_sig=street_sig, unit_sig=unit_sig
            )
        )
        if not has_sigs:
            return False
        return bool(await preparation_admission.read_scalar(callbacks.database, v9_probe_sql))
    if not callable(getattr(callbacks.database, "scalar", None)):
        return False
    if not bool(await callbacks.database.scalar(exists_sql, street_sig=street_sig, unit_sig=unit_sig)):
        return False
    return bool(await callbacks.database.scalar(v9_probe_sql))


async def _source_stats_column_flags(
    has_source_stats_table: bool,
    db_schema: str,
    callbacks: PayerCorroborationCallbacks,
) -> tuple[bool, bool, bool, bool]:
    """Return ``(has_v8_cols, has_version_col, has_pq_cols, has_avg_other_col)`` for source_stats."""
    if not has_source_stats_table:
        return False, False, False, False
    has_col = callbacks.has_table_column
    return (
        await _has_v8_stats_columns(True, db_schema, callbacks),
        await has_col(db_schema, "address_corroboration_source_stats", "scoring_version"),
        await has_col(db_schema, "address_corroboration_source_stats", "sensitivity_p")
        and await has_col(db_schema, "address_corroboration_source_stats", "false_positive_q"),
        await has_col(db_schema, "address_corroboration_source_stats", "source_avg_other_families"),
    )


async def _second_line_column_flags(
    db_schema: str,
    stage_table: str,
    has_overlay: bool,
    has_mrf_evidence: bool,
    has_hospital: bool,
    callbacks: PayerCorroborationCallbacks,
) -> tuple[bool, bool, bool, bool]:
    """Return ``(stage, overlay, mrf, hospital)`` second-line column presence flags."""
    has_col = callbacks.has_table_column
    return (
        await has_col(db_schema, stage_table, "second_line"),
        has_overlay and await has_col(db_schema, "provider_directory_address_overlay", "second_line"),
        has_mrf_evidence and await has_col(db_schema, "mrf_address_evidence", "second_line"),
        has_hospital and await has_col(db_schema, "provider_enrollment_hospital", "address_line_2"),
    )


async def _table_readability_flags(
    request: PayerCorroborationRequest,
    overlay_physical: str,
    archive_physical: str,
    callbacks: PayerCorroborationCallbacks,
) -> tuple[bool, bool, bool, bool, bool, bool, bool, bool]:
    """Check readability of source, overlay, dataset, archive, hospital, MRF, and stats tables."""
    db_schema = request.db_schema
    has_overlay = await _is_available_readable(
        request, "provider_directory_address_overlay", overlay_physical, callbacks
    )
    has_source = await _is_available_readable(
        request, "provider_directory_source", "provider_directory_source", callbacks
    )
    has_dataset = has_source and await _is_available_readable(
        request, "provider_directory_endpoint_dataset", "provider_directory_endpoint_dataset", callbacks
    )
    has_archive = await _is_available_readable(request, "address_archive_v2", archive_physical, callbacks)
    has_hospital = await _is_available_readable(
        request, "provider_enrollment_hospital", "provider_enrollment_hospital", callbacks
    )
    has_mrf_evidence = await _is_table_readable(db_schema, "mrf_address_evidence", callbacks)
    source_stats_exists, has_source_stats_table = await _relation_exists_and_readable(
        db_schema, "address_corroboration_source_stats", callbacks
    )
    return (
        has_overlay,
        has_source,
        has_dataset,
        has_archive,
        has_hospital,
        has_mrf_evidence,
        source_stats_exists,
        has_source_stats_table,
    )


def _pointer_table_state_sql() -> str:
    ptr_rel = storage_relation(named_source_editions.POINTER_SCHEMA, named_source_editions.POINTER_TABLE)
    ptr_schema_lit = payer_corroboration._sql_literal(named_source_editions.POINTER_SCHEMA)
    ptr_rel_lit = payer_corroboration._sql_literal(ptr_rel)
    return (
        "SELECT CASE "
        f"WHEN to_regnamespace(format('%I', {ptr_schema_lit})) IS NULL THEN 'missing' "
        f"WHEN NOT has_schema_privilege(current_user, to_regnamespace(format('%I', {ptr_schema_lit})), 'USAGE') "
        "THEN 'unreadable' "
        f"WHEN to_regclass({ptr_rel_lit}) IS NULL THEN 'missing' "
        f"WHEN has_table_privilege(current_user, to_regclass({ptr_rel_lit}), 'SELECT') THEN 'readable' "
        "ELSE 'unreadable' END;"
    )


def _edition_attr_exists_sql(attr_name: str) -> str:
    return (
        "CASE WHEN to_regnamespace(format('%I', p.schema_name)) IS NULL THEN false "
        "WHEN NOT has_schema_privilege(current_user, to_regnamespace(format('%I', p.schema_name)), 'USAGE') "
        "THEN false "
        "ELSE EXISTS (SELECT 1 FROM pg_catalog.pg_attribute "
        "WHERE attrelid = to_regclass(format('%I.provider_directory_endpoint_dataset', p.schema_name)) "
        f"AND attname = '{attr_name}' AND attnum > 0 AND NOT attisdropped) END"
    )


def _edition_pointers_sql() -> str:
    ptr_rel = storage_relation(named_source_editions.POINTER_SCHEMA, named_source_editions.POINTER_TABLE)
    return (
        "SELECT p.endpoint_id, p.dataset_id, p.schema_name, "
        "CASE WHEN to_regnamespace(format('%I', p.schema_name)) IS NULL THEN 'missing' "
        "WHEN NOT has_schema_privilege(current_user, to_regnamespace(format('%I', p.schema_name)), 'USAGE') "
        "THEN 'unreadable' "
        "WHEN to_regclass(format('%I.provider_directory_endpoint_dataset', p.schema_name)) IS NULL THEN 'missing' "
        "WHEN has_table_privilege(current_user, to_regclass(format('%I.provider_directory_endpoint_dataset', "
        "p.schema_name)), 'SELECT') THEN 'readable' "
        "ELSE 'unreadable' END AS header_state, "
        f"{_edition_attr_exists_sql('import_run_id')} AS has_import_run "
        f"FROM {ptr_rel} AS p "
        "WHERE p.catalog_schema = :catalog_schema "
        "ORDER BY p.endpoint_id;"
    )


def _header_from_edition(edition: Any, db_schema: str) -> payer_corroboration.EndpointDatasetHeader | None:
    if isinstance(edition, payer_corroboration.EndpointDatasetHeader):
        return edition
    header = getattr(edition, "header", None)
    if not isinstance(header, dict):
        return None
    edition_schema = getattr(edition, "catalog_schema", db_schema)
    if edition_schema != db_schema:
        logger.warning(
            "Skipping named edition for endpoint %s: catalog_schema %r differs from %r",
            getattr(edition, "endpoint_id", None),
            edition_schema,
            db_schema,
        )
        return None
    if (
        header.get("status") != "published"
        or header.get("is_current") is not True
        or header.get("published_at") is None
        or header.get("superseded_at") is not None
    ):
        return None
    endpoint_id = str(getattr(edition, "endpoint_id", None) or header.get("endpoint_id") or "").strip()
    if not endpoint_id:
        return None
    return payer_corroboration.EndpointDatasetHeader(
        endpoint_id=endpoint_id,
        published_at=header["published_at"],
        acquisition_root_run_id=header.get("acquisition_root_run_id"),
        import_run_id=header.get("import_run_id"),
        dataset_id=getattr(edition, "dataset_id", None) or header.get("dataset_id"),
    )


def _extract_edition_headers(
    editions: Sequence[Any], db_schema: str
) -> tuple[payer_corroboration.EndpointDatasetHeader, ...]:
    extracted_headers = [_header_from_edition(edition, db_schema) for edition in editions]
    return tuple(header for header in extracted_headers if header is not None)


async def _read_corrob_scalar(callbacks: PayerCorroborationCallbacks, statement: str, **params: Any) -> Any:
    if preparation_admission._ADMISSION.get() is not None:
        return await preparation_admission.read_scalar(callbacks.database, statement, **params)
    if callable(getattr(callbacks.database, "scalar", None)):
        return await callbacks.database.scalar(statement, **params)
    return None


async def _read_corrob_all(callbacks: PayerCorroborationCallbacks, statement: str, **params: Any) -> list[Any]:
    if preparation_admission._ADMISSION.get() is not None:
        return list(await preparation_admission.read_all(callbacks.database, statement, **params))
    if callable(getattr(callbacks.database, "all", None)):
        return list(await callbacks.database.all(statement, **params))
    return []


def _record_as_dict(record: Any, columns: tuple[str, ...]) -> dict[str, Any]:
    mapping = getattr(record, "_mapping", None)
    if mapping is not None:
        return dict(mapping)
    if isinstance(record, dict):
        return dict(record)
    return dict(zip(columns, record, strict=True))


def _validated_edition_schema(schema_name: str) -> str:
    cleaned = str(schema_name or "").strip()
    if not cleaned or cleaned in {"public", "information_schema"} or cleaned.startswith("pg_"):
        raise RuntimeError(f"Invalid named edition schema {schema_name!r}")
    storage_identifier(cleaned)
    return cleaned


def _edition_batch_query(chunk: Sequence[dict[str, Any]], offset: int) -> tuple[str, dict[str, Any]]:
    branches: list[str] = []
    params_by_key: dict[str, Any] = {}
    for idx, pointer in enumerate(chunk):
        relation = storage_relation(pointer["schema_name"], named_source_editions.HEADER)
        imp_expr = "import_run_id::text" if pointer["has_import_run"] else "NULL::text"
        param_key = f"dataset_id_{idx}"
        params_by_key[param_key] = pointer["dataset_id"]
        branches.append(
            f"SELECT {offset + idx} AS _edition_index, "
            f"endpoint_id::text AS endpoint_id, dataset_id::text AS dataset_id, "
            f"published_at AS published_at, "
            f"acquisition_root_run_id::text AS acquisition_root_run_id, "
            f"{imp_expr} AS import_run_id "
            f"FROM {relation} "
            f"WHERE dataset_id = :{param_key} AND status = 'published' "
            "AND COALESCE(is_current, false) = true AND published_at IS NOT NULL AND superseded_at IS NULL"
        )
    return " UNION ALL ".join(branches), params_by_key


def _validated_pointer_rows(raw_pointers: Sequence[Any]) -> list[dict[str, Any]]:
    pointer_cols = ("endpoint_id", "dataset_id", "schema_name", "header_state", "has_import_run")
    pointers: list[dict[str, Any]] = []
    for raw_ptr in raw_pointers:
        ptr = _record_as_dict(raw_ptr, pointer_cols)
        ptr["schema_name"] = _validated_edition_schema(ptr["schema_name"])
        if ptr["header_state"] != "readable":
            raise RuntimeError(
                f'V11 payer corroboration cannot read named edition "{ptr["schema_name"]}".'
                f"{named_source_editions.HEADER} for endpoint {ptr['endpoint_id']} (state={ptr['header_state']})."
            )
        pointers.append(ptr)
    return pointers


def _validated_discovered_header(
    ptr: dict[str, Any], hdr: dict[str, Any] | None
) -> payer_corroboration.EndpointDatasetHeader:
    if (
        hdr is None
        or str(hdr.get("endpoint_id") or "") != str(ptr["endpoint_id"])
        or str(hdr.get("dataset_id") or "") != str(ptr["dataset_id"])
    ):
        raise RuntimeError(
            f'V11 payer corroboration named edition "{ptr["schema_name"]}".{named_source_editions.HEADER} '
            f"missing or mismatched published header for endpoint {ptr['endpoint_id']}."
        )
    return payer_corroboration.EndpointDatasetHeader(
        endpoint_id=str(hdr["endpoint_id"]),
        published_at=hdr["published_at"],
        acquisition_root_run_id=hdr.get("acquisition_root_run_id"),
        import_run_id=hdr.get("import_run_id"),
        dataset_id=hdr.get("dataset_id"),
    )


async def _fetch_discovered_headers(
    db_schema: str, callbacks: PayerCorroborationCallbacks
) -> tuple[payer_corroboration.EndpointDatasetHeader, ...]:
    pointers = _validated_pointer_rows(
        await _read_corrob_all(callbacks, _edition_pointers_sql(), catalog_schema=db_schema)
    )
    header_cols = (
        "_edition_index",
        "endpoint_id",
        "dataset_id",
        "published_at",
        "acquisition_root_run_id",
        "import_run_id",
    )
    headers_by_index: dict[int, dict[str, Any]] = {}
    for offset in range(0, len(pointers), 64):
        chunk = pointers[offset : offset + 64]
        query_sql, query_params = _edition_batch_query(chunk, offset)
        for raw_hdr in await _read_corrob_all(callbacks, query_sql, **query_params):
            hdr = _record_as_dict(raw_hdr, header_cols)
            ed_idx = int(hdr["_edition_index"])
            if ed_idx in headers_by_index:
                raise RuntimeError(f"Duplicate named edition header for pointer index {ed_idx}")
            headers_by_index[ed_idx] = hdr
    return tuple(_validated_discovered_header(ptr, headers_by_index.get(idx)) for idx, ptr in enumerate(pointers))


async def _discover_named_headers(
    db_schema: str, callbacks: PayerCorroborationCallbacks
) -> tuple[payer_corroboration.EndpointDatasetHeader, ...]:
    if preparation_admission._ADMISSION.get() is None and not (
        callable(getattr(callbacks.database, "scalar", None)) and callable(getattr(callbacks.database, "all", None))
    ):
        return ()
    pointer_state = await _read_corrob_scalar(callbacks, _pointer_table_state_sql())
    if pointer_state == "missing":
        return ()
    if pointer_state != "readable":
        ptr_rel = storage_relation(named_source_editions.POINTER_SCHEMA, named_source_editions.POINTER_TABLE)
        raise RuntimeError(
            f"V11 payer corroboration cannot read named edition pointer {ptr_rel} (state={pointer_state!r})."
        )
    can_wrap_snapshot = (
        preparation_admission._ADMISSION.get() is None
        and callable(getattr(callbacks.database, "transaction", None))
        and callable(getattr(callbacks.database, "status", None))
        and getattr(callbacks.database, "_transaction_binding", lambda: None)() is None
        and getattr(callbacks.database, "_reader_binding", lambda: None)() is None
    )
    if can_wrap_snapshot:
        async with callbacks.database.transaction():
            await callbacks.database.status("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            return await _fetch_discovered_headers(db_schema, callbacks)
    return await _fetch_discovered_headers(db_schema, callbacks)


async def _resolve_named_headers(
    request: PayerCorroborationRequest,
    has_source: bool,
    callbacks: PayerCorroborationCallbacks,
) -> tuple[payer_corroboration.EndpointDatasetHeader, ...]:
    if not has_source:
        return ()
    if request.named_editions is not None:
        return _extract_edition_headers(request.named_editions, request.db_schema)
    if candidate_preparation.current() is not None:
        return _extract_edition_headers(candidate_preparation._NAMED_EDITIONS.get(), request.db_schema)
    if named_source_editions._ADDRESS_EDITIONS_BOUND.get():
        return _extract_edition_headers(named_source_editions._ADDRESS_EDITIONS.get(), request.db_schema)
    if source_policy.is_source_storage_required():
        return ()
    return await _discover_named_headers(request.db_schema, callbacks)


async def _optional_corroboration_column_flags(
    db_schema: str,
    stage_table: str,
    *,
    has_overlay: bool,
    has_source: bool,
    has_dataset: bool,
    callbacks: PayerCorroborationCallbacks,
) -> dict[str, bool]:
    has_col = callbacks.has_table_column
    return {
        "has_overlay_premise": has_overlay
        and await has_col(db_schema, "provider_directory_address_overlay", "premise_key"),
        "has_overlay_published_at": has_overlay
        and await has_col(db_schema, "provider_directory_address_overlay", "published_at"),
        "has_overlay_telehealth_only_col": has_overlay
        and await has_col(db_schema, "provider_directory_address_overlay", "is_telehealth_only"),
        "has_dataset_acquisition_root": has_dataset
        and await has_col(db_schema, "provider_directory_endpoint_dataset", "acquisition_root_run_id"),
        "has_eligible_col": has_source
        and await has_col(db_schema, "provider_directory_source", "corroboration_eligible"),
        "has_first_party_operator_col": has_source
        and await has_col(db_schema, "provider_directory_source", "is_first_party_operator"),
        "has_global_logit_col": await has_col(db_schema, stage_table, "global_logit"),
        "has_building_key_col": await has_col(db_schema, stage_table, "building_key"),
        "has_entity_subtype_col": await has_col(db_schema, stage_table, "entity_subtype"),
        "has_stage_telehealth_only_col": await has_col(db_schema, stage_table, "is_telehealth_only"),
        "has_payer_logits_col": await has_col(db_schema, stage_table, "payer_positive_logits"),
    }


async def _resolve_corroboration_availability(
    request: PayerCorroborationRequest,
    callbacks: PayerCorroborationCallbacks,
) -> _CorroborationAvailability:
    """Inspect readable source tables, schema columns, and SQL canonicalization functions."""
    db_schema = request.db_schema
    overlay_physical = candidate_preparation.table_name("provider_directory_address_overlay")
    archive_physical = candidate_preparation.table_name("address_archive_v2")
    flags = await _table_readability_flags(request, overlay_physical, archive_physical, callbacks)
    has_overlay, has_source, has_dataset, has_archive, has_hospital, has_mrf, stats_exists, has_stats = flags
    has_v8_cols, has_version_col, has_pq_cols, has_avg_other_col = await _source_stats_column_flags(
        has_stats, db_schema, callbacks
    )
    captive_exists, has_captive = await _relation_exists_and_readable(
        db_schema, "address_corroboration_captive_buildings", callbacks
    )
    stage_l2, overlay_l2, mrf_l2, hospital_l2 = await _second_line_column_flags(
        db_schema, request.stage_table, has_overlay, has_mrf, has_hospital, callbacks
    )
    optional_cols = await _optional_corroboration_column_flags(
        db_schema,
        request.stage_table,
        has_overlay=has_overlay,
        has_source=has_source,
        has_dataset=has_dataset,
        callbacks=callbacks,
    )
    return _CorroborationAvailability(
        has_overlay=has_overlay,
        has_source=has_source,
        has_dataset=has_dataset,
        has_archive=has_archive,
        has_mrf_evidence=has_mrf,
        has_mrf_year=has_mrf and await callbacks.has_table_column(db_schema, "mrf_address_evidence", "year"),
        has_registry=await _has_registry_tables(has_mrf, db_schema, callbacks),
        has_hospital=has_hospital,
        overlay_physical=overlay_physical,
        archive_physical=archive_physical,
        source_stats_exists=stats_exists,
        has_source_stats_table=has_stats,
        has_source_stats_v8_cols=has_v8_cols,
        has_source_stats_version_col=has_version_col,
        has_source_stats_pq_cols=has_pq_cols,
        has_source_stats_avg_other_col=has_avg_other_col,
        captive_buildings_exists=captive_exists,
        has_captive_buildings_table=has_captive,
        has_stage_second_line_col=stage_l2,
        has_overlay_second_line_col=overlay_l2,
        has_mrf_second_line_col=mrf_l2,
        has_hospital_second_line_col=hospital_l2,
        has_npi_registry_dates=await _has_npi_registry_dates(db_schema, callbacks),
        has_npi_taxonomy_table=await _has_npi_taxonomy_table(db_schema, callbacks),
        has_addr_canon_function=await _has_addr_canon_function(db_schema, callbacks),
        named_dataset_headers=await _resolve_named_headers(request, has_source, callbacks),
        **optional_cols,
    )


def _has_isolated_rust_context(database: Any) -> bool:
    """Return True when corroboration runs outside managed preparation, source-policy, or bound sessions."""
    return (
        preparation_admission._ADMISSION.get() is None
        and ordinary_preparation.current() is None
        and candidate_preparation.current() is None
        and not candidate_preparation.has_source_query()
        and source_policy._FACTORY.get() is None
        and source_policy._PUBLISHER.get() is None
        and all(
            callable(getattr(database, attr, None))
            for attr in ("_transaction_binding", "_reader_binding", "acquire_driver")
        )
        and database._transaction_binding() is None
        and database._reader_binding() is None
    )


def _resolve_rust_binary(
    callbacks: PayerCorroborationCallbacks,
    availability: _CorroborationAvailability,
    affected_group_table: str | None,
) -> Any:
    # Standalone full and partial refreshes can stream via the Rust scorer (partial uses
    # pinned published calibration via --stats-in). Managed preparations and bound sessions
    # remain on SQL so all scratch stays inside their caller-owned scope.
    if not _has_isolated_rust_context(callbacks.database):
        return None
    is_rust_enabled = (
        payer_corroboration.DEFAULT_PAYER_CORROBORATION_RUST_ENABLED
        and availability.has_global_logit_col
        and availability.has_building_key_col
    )
    if not is_rust_enabled:
        return None
    binary = payer_corroboration.resolve_rust_scorer_binary()
    if binary is None and affected_group_table is not None:
        logger.warning(
            "Partial payer corroboration requested Rust scoring but %s binary is unavailable; falling back to SQL.",
            payer_corroboration.RUST_SCORER_BIN_NAME,
        )
    return binary


def _office_alias_config(
    request: PayerCorroborationRequest, availability: _CorroborationAvailability
) -> payer_corroboration.AliasSqlConfig:
    return payer_corroboration.AliasSqlConfig(
        overlay_table=availability.overlay_physical if availability.has_overlay else None,
        has_overlay_premise_key=availability.has_overlay_premise,
        has_mrf_evidence=availability.has_mrf_evidence,
        archive_table=availability.archive_physical if availability.has_archive else None,
        affected_group_table=request.affected_group_table,
        has_stage_second_line=getattr(availability, "has_stage_second_line_col", False),
        has_overlay_second_line=getattr(availability, "has_overlay_second_line_col", False),
        has_mrf_second_line=getattr(availability, "has_mrf_second_line_col", False),
        has_stage_telehealth_only=getattr(availability, "has_stage_telehealth_only_col", False),
        has_overlay_telehealth_only=getattr(availability, "has_overlay_telehealth_only_col", False),
    )


def _office_alias_query(request: PayerCorroborationRequest, availability: _CorroborationAvailability) -> str:
    return payer_corroboration.score_aliases_sql(
        request.db_schema, request.stage_table, config=_office_alias_config(request, availability)
    )


@asynccontextmanager
async def _office_alias_table(request, availability, runtime):
    schema, name = request.db_schema, runtime.alias_table
    mode = "UNLOGGED " if runtime.is_unlogged else ""
    await preparation_admission.create_stage_sql(
        schema,
        name,
        f"CREATE {mode}TABLE {schema}.{name} (npi bigint NOT NULL, legacy_key text NOT NULL, "
        "building_key text NOT NULL, PRIMARY KEY (npi,legacy_key))",
        context=request.context_by_key,
        run_id=request.run_id,
        phase="entity-address-unified creating office alias table",
    )
    try:
        # Keep the national scan outside the bounded candidate-name registration transaction.
        query = _office_alias_query(request, availability)
        await preparation_admission.tuned_status(f"INSERT INTO {schema}.{name} (npi,legacy_key,building_key) {query}")
        await preparation_admission.tuned_status(f"ANALYZE {schema}.{name}")
        yield
    finally:
        await preparation_admission.drop_stage(schema, name)


def _build_source_stats_entries(report_by_field: dict[str, Any]) -> list[dict[str, Any]]:
    version = report_by_field["scoring_version"]
    entries: list[dict[str, Any]] = []
    by_channel_parent: dict[tuple[str, str], dict[str, Any]] = {}
    for weight in report_by_field["sources"]:
        entry_by_field: dict[str, Any] = {**weight, "scoring_version": version, "canonical_parent_key": None}
        entries.append(entry_by_field)
        by_channel_parent[(str(entry_by_field["channel"]), str(entry_by_field["parent_key"]))] = entry_by_field
    for merge in report_by_field.get("clone_merges") or ():
        channel = merge["channel"]
        source_parent = merge["source_parent"]
        merged_into = merge["merged_into"]
        if (channel, source_parent) in by_channel_parent:
            continue
        canonical = by_channel_parent.get((channel, merged_into))
        if canonical is None:
            continue
        entries.append(
            {
                "channel": channel,
                "parent_key": source_parent,
                "n_npis": 0,
                "avg_locs_per_npi": 0.0,
                "p": canonical["p"],
                "q": canonical["q"],
                "llr_pos": canonical["llr_pos"],
                "llr_neg": canonical["llr_neg"],
                "scoring_version": version,
                "canonical_parent_key": merged_into,
                "covered_states": canonical.get("covered_states"),
                "high_rho_peers": canonical.get("high_rho_peers"),
                "source_avg_other_families": canonical.get("source_avg_other_families"),
            }
        )
    return entries


def _resolve_preexported_corrob_stage(
    request: PayerCorroborationRequest,
    availability: _CorroborationAvailability,
) -> tuple[tuple[Any, ...], int | None]:
    if not (
        request.affected_group_table is None
        and availability.has_entity_subtype_col
        and getattr(availability, "has_stage_second_line_col", False)
        and getattr(availability, "has_stage_telehealth_only_col", False)
        and bool(getattr(availability, "has_npi_registry_dates", False))
        == bool(request.context_by_key.get("rust_unified_corrob_has_npi_dates", False))
    ):
        return (), None
    raw_paths = tuple(request.context_by_key.get("rust_unified_corrob_stage_paths") or ())
    if raw_paths and all(path.exists() for path in raw_paths):
        return raw_paths, request.context_by_key.get("rust_unified_corrob_stage_rows")
    return (), None


def _build_rust_corroboration_config(
    request: PayerCorroborationRequest,
    availability: _CorroborationAvailability,
    runtime: _CorroborationRuntime,
    *,
    source_stats_snapshot_json: str | None,
    captive_buildings_snapshot_json: str | None = None,
) -> payer_corroboration_rust.RustCorroborationConfig:
    """Build the Rust corroboration runner configuration from detected schema capabilities."""
    is_fresh = geo_rewrite.is_fresh_stage(request.stage_table, request.context_by_key)
    defer_stage_rewrite = (
        is_fresh
        and request.affected_group_table is None
        and bool(request.context_by_key.get("publish_requested"))
        and not bool(request.context_by_key.get("test_mode"))
    )
    preexported_paths, preexported_rows = _resolve_preexported_corrob_stage(request, availability)
    return payer_corroboration_rust.RustCorroborationConfig(
        has_overlay=availability.has_overlay,
        has_source=availability.has_source,
        has_dataset=availability.has_dataset,
        has_eligible_column=availability.has_eligible_col,
        has_first_party_operator_column=getattr(availability, "has_first_party_operator_col", False),
        has_overlay_premise=availability.has_overlay_premise,
        has_overlay_published_at=availability.has_overlay_published_at,
        has_dataset_acquisition_root=availability.has_dataset_acquisition_root,
        has_mrf_evidence=availability.has_mrf_evidence,
        has_mrf_year=availability.has_mrf_year,
        has_registry=availability.has_registry,
        has_hospital=availability.has_hospital,
        alias_query=_office_alias_query(request, availability),
        overlay_table=availability.overlay_physical,
        affected_group_table=request.affected_group_table,
        has_entity_subtype=availability.has_entity_subtype_col,
        archive_table=availability.archive_physical if availability.has_archive else None,
        has_stage_second_line=getattr(availability, "has_stage_second_line_col", False),
        has_overlay_second_line=getattr(availability, "has_overlay_second_line_col", False),
        has_mrf_second_line=getattr(availability, "has_mrf_second_line_col", False),
        has_hospital_second_line=getattr(availability, "has_hospital_second_line_col", False),
        has_npi_registry_dates=getattr(availability, "has_npi_registry_dates", False),
        has_npi_taxonomy=getattr(availability, "has_npi_taxonomy_table", False),
        has_overlay_telehealth_only=getattr(availability, "has_overlay_telehealth_only_col", False),
        has_stage_telehealth_only=getattr(availability, "has_stage_telehealth_only_col", False),
        named_dataset_headers=getattr(availability, "named_dataset_headers", ()),
        shards=runtime.shards,
        is_fresh_stage=is_fresh,
        source_stats_snapshot_json=source_stats_snapshot_json,
        captive_buildings_snapshot_json=captive_buildings_snapshot_json,
        alias_config=_office_alias_config(request, availability),
        enforce_virtual_only_scores=getattr(availability, "has_stage_telehealth_only_col", False),
        defer_stage_rewrite=defer_stage_rewrite,
        preexported_stage_paths=preexported_paths,
        preexported_stage_rows=preexported_rows,
    )


def _record_rust_corroboration_stats(
    request: PayerCorroborationRequest,
    availability: _CorroborationAvailability,
    report_by_field: dict[str, Any],
    source_stats_snapshot_json: str | None,
) -> None:
    if (
        not availability.has_source_stats_table
        or request.affected_group_table is not None
        or source_stats_snapshot_json is not None
    ):
        return
    # A separate publisher may finish the handoff after the scorer has changed.
    request.context_by_key["payer_source_stats"] = _build_source_stats_entries(report_by_field)
    request.context_by_key["payer_source_stats_fitted"] = True
    raw_captive = report_by_field.get("captive_buildings")
    if not isinstance(raw_captive, list):
        raise RuntimeError(
            f"Rust corroboration report missing required 'captive_buildings' list (got {type(raw_captive).__name__})."
        )
    request.context_by_key["payer_captive_buildings"] = payer_corroboration_rust._validate_captive_publish_entries(
        raw_captive
    )
    request.context_by_key["payer_captive_buildings_fitted"] = True


async def _run_rust_corroboration(
    rust_binary: Any,
    request: PayerCorroborationRequest,
    callbacks: PayerCorroborationCallbacks,
    availability: _CorroborationAvailability,
    runtime: _CorroborationRuntime,
    *,
    source_stats_snapshot_json: str | None = None,
    captive_buildings_snapshot_json: str | None = None,
) -> dict[str, Any]:
    """Analyze the stage table, invoke the Rust corroboration scorer, and record timings/stats."""
    started = time.monotonic()
    await callbacks.run_sql_phase(
        f"ANALYZE {request.db_schema}.{request.stage_table};",
        context=request.context_by_key,
        run_id=request.run_id,
        phase="entity-address-unified analyzing corroboration stage",
        unit="tables",
        done=0,
        total=1,
        message="analyzing staged addresses before payer corroboration",
        emit_start=True,
        emit_done=True,
    )
    rust_config = _build_rust_corroboration_config(
        request,
        availability,
        runtime,
        source_stats_snapshot_json=source_stats_snapshot_json,
        captive_buildings_snapshot_json=captive_buildings_snapshot_json,
    )
    report_by_field = await payer_corroboration_rust.run_rust_payer_corroboration(
        rust_binary,
        request.db_schema,
        request.stage_table,
        rust_config,
        database=callbacks.database,
    )
    _record_rust_corroboration_stats(request, availability, report_by_field, source_stats_snapshot_json)
    callbacks.record_phase_timing(
        request.context_by_key,
        "entity-address-unified rust v5 payer corroboration",
        time.monotonic() - started,
        int(report_by_field.get("total_stage_rows") or 0),
    )
    return report_by_field


async def _load_corroboration_pairs(
    request: PayerCorroborationRequest,
    callbacks: PayerCorroborationCallbacks,
    availability: _CorroborationAvailability,
    runtime: _CorroborationRuntime,
) -> None:
    if availability.has_overlay:
        fhir_config = payer_corroboration.FhirCorroborationSqlConfig(
            shards=runtime.shards,
            has_source_table=availability.has_source,
            has_dataset_table=availability.has_dataset,
            has_eligible_column=availability.has_eligible_col,
            has_first_party_operator_column=getattr(availability, "has_first_party_operator_col", False),
            has_overlay_premise_key=availability.has_overlay_premise,
            has_overlay_published_at=availability.has_overlay_published_at,
            has_dataset_acquisition_root=availability.has_dataset_acquisition_root,
            affected_group_table=request.affected_group_table,
            overlay_table=availability.overlay_physical,
            alias_table=runtime.alias_table,
            has_second_line_column=getattr(availability, "has_overlay_second_line_col", False),
            has_overlay_telehealth_only=getattr(availability, "has_overlay_telehealth_only_col", False),
            named_dataset_headers=getattr(availability, "named_dataset_headers", ()),
        )
        fhir_source = payer_corroboration.fhir_observations(request.db_schema, fhir_config)
        await _load_channel(request, callbacks, runtime, fhir_config, fhir_source)
    if availability.has_mrf_evidence:
        mrf_config = payer_corroboration.MrfCorroborationSqlConfig(
            shards=runtime.shards,
            has_registry_tables=availability.has_registry,
            has_year_column=availability.has_mrf_year,
            affected_group_table=request.affected_group_table,
            alias_table=runtime.alias_table,
            archive_table=availability.archive_physical if availability.has_archive else None,
            has_second_line_column=getattr(availability, "has_mrf_second_line_col", False),
        )
        mrf_source = payer_corroboration.mrf_observations(request.db_schema, mrf_config)
        await _load_channel(request, callbacks, runtime, mrf_config, mrf_source)


async def _load_channel(request, callbacks, runtime, config, source):
    schema, table = request.db_schema, runtime.corrob_table
    phase, label = ("fhir", "FHIR") if source.channel == "f" else ("mrf", "ACA MRF")
    await callbacks.run_sql_phase(
        payer_corroboration.insert_payer_observations_sql(schema, table, config, source),
        context=request.context_by_key,
        run_id=request.run_id,
        phase=f"entity-address-unified loading {phase} payer corroboration",
        unit="rows",
        done=0,
        total=1,
        message=f"loading distinct {label} payer-building pairs",
        emit_start=True,
        emit_done=True,
        **partial_pairs.phase_options(callbacks, schema, table, config, source),
    )


async def _index_corroboration_pairs(
    request: PayerCorroborationRequest,
    callbacks: PayerCorroborationCallbacks,
    runtime: _CorroborationRuntime,
) -> None:
    await callbacks.run_sql_phase(
        payer_corroboration.index_payer_corroboration_table_sql(request.db_schema, runtime.corrob_table),
        context=request.context_by_key,
        run_id=request.run_id,
        phase="entity-address-unified indexing payer corroboration",
        unit="indexes",
        done=0,
        total=1,
        message="indexing payer corroboration work table",
        emit_start=True,
        emit_done=True,
    )
    await callbacks.run_sql_phase(
        f"ANALYZE {request.db_schema}.{runtime.corrob_table};",
        context=request.context_by_key,
        run_id=request.run_id,
        phase="entity-address-unified analyzing payer corroboration",
        unit="tables",
        done=0,
        total=1,
        message="analyzing payer corroboration work table",
        emit_start=True,
        emit_done=True,
    )


async def _prepare_hospital_buildings(
    request: PayerCorroborationRequest,
    callbacks: PayerCorroborationCallbacks,
    availability: _CorroborationAvailability,
    runtime: _CorroborationRuntime,
) -> str:
    hospital_table = payer_corroboration.hospital_buildings_table_name(request.stage_table)
    await preparation_admission.create_stage_sql(
        request.db_schema,
        hospital_table,
        payer_corroboration.prepare_hospital_buildings_table_sql(
            request.db_schema,
            hospital_table,
            unlogged=runtime.is_unlogged,
        ),
        context=request.context_by_key,
        run_id=request.run_id,
        phase="entity-address-unified preparing hospital buildings",
        unit="tables",
        done=0,
        total=1,
        message="creating hospital building work table",
        emit_start=True,
        emit_done=True,
    )
    try:
        await callbacks.run_sql_phase(
            payer_corroboration.load_hospital_buildings_table_sql(
                request.db_schema,
                hospital_table,
                has_archive_table=availability.has_archive,
                archive_table=availability.archive_physical,
                has_second_line_column=getattr(availability, "has_hospital_second_line_col", False),
            ),
            context=request.context_by_key,
            run_id=request.run_id,
            phase="entity-address-unified loading hospital buildings",
            unit="rows",
            done=0,
            total=1,
            message="loading distinct hospital building keys",
            emit_start=True,
            emit_done=True,
        )
    except BaseException:
        await preparation_admission.drop_stage(request.db_schema, hospital_table)
        raise
    return hospital_table


@dataclass(frozen=True)
class _CorroborationDateCutoffs:
    recent_cutoff_iso: str
    stale_primary_cutoff_iso: str
    recent_12m_cutoff_iso: str | None = None
    recent_6m_cutoff_iso: str | None = None


def _build_shard_sql_config(
    request: PayerCorroborationRequest,
    availability: _CorroborationAvailability,
    runtime: _CorroborationRuntime,
    hospital_table: str | None,
    remainder: int,
    *,
    date_cutoffs: _CorroborationDateCutoffs,
    source_stats_snapshot_json: str | None = None,
    captive_buildings_snapshot_json: str | None = None,
) -> payer_corroboration.ShardCorroborationSqlConfig:
    """Assemble the SQL shard configuration for one corroboration remainder."""
    return payer_corroboration.ShardCorroborationSqlConfig(
        shards=runtime.shards,
        shard=remainder,
        hospital_table=hospital_table,
        has_source_stats_table=availability.has_source_stats_table,
        has_source_stats_v8_columns=getattr(availability, "has_source_stats_v8_cols", False),
        has_source_stats_version_column=getattr(availability, "has_source_stats_version_col", False),
        has_source_stats_pq_columns=getattr(availability, "has_source_stats_pq_cols", True),
        has_source_stats_avg_other_column=getattr(availability, "has_source_stats_avg_other_col", False),
        has_captive_buildings_table=getattr(availability, "has_captive_buildings_table", False),
        has_global_logit_column=availability.has_global_logit_col,
        has_building_key_column=availability.has_building_key_col,
        has_entity_subtype_column=getattr(availability, "has_entity_subtype_col", False),
        has_payer_logits_column=True,
        alias_table=runtime.alias_table,
        affected_group_table=request.affected_group_table,
        has_second_line_column=getattr(availability, "has_stage_second_line_col", False),
        has_npi_registry_dates=getattr(availability, "has_npi_registry_dates", False),
        has_npi_taxonomy_table=getattr(availability, "has_npi_taxonomy_table", False),
        has_telehealth_only_column=getattr(availability, "has_stage_telehealth_only_col", False),
        recent_cutoff_iso=date_cutoffs.recent_cutoff_iso,
        stale_primary_cutoff_iso=date_cutoffs.stale_primary_cutoff_iso,
        recent_12m_cutoff_iso=date_cutoffs.recent_12m_cutoff_iso,
        recent_6m_cutoff_iso=date_cutoffs.recent_6m_cutoff_iso,
        source_stats_snapshot_json=source_stats_snapshot_json,
        captive_buildings_snapshot_json=captive_buildings_snapshot_json,
    )


async def _run_corroboration_shard_batches(
    runtime: _CorroborationRuntime,
    callbacks: PayerCorroborationCallbacks,
    apply_shard: Callable[[int], Awaitable[None]],
) -> None:
    """Execute SQL corroboration shards concurrently outside transactions, sequentially inside them."""
    if runtime.shards > 1 and callbacks.database._transaction_binding() is None:
        sem = asyncio.Semaphore(runtime.concurrency)

        async def _guarded(remainder: int) -> None:
            async with sem:
                await apply_shard(remainder)

        await address_batches.gather(*(_guarded(i) for i in range(runtime.shards)))
    else:
        for remainder in range(runtime.shards):
            await apply_shard(remainder)


# The planner has no statistics for the scorer's CTEs, expects one row and nests loops over them. Dozens of its
# sorts and hashes hold work_mem at once in every concurrent shard, so more only costs memory.
_SHARD_STATEMENT_SETTINGS = (("enable_nestloop", "off"), ("work_mem", "16MB"))


async def _apply_corroboration_shards(
    request: PayerCorroborationRequest,
    callbacks: PayerCorroborationCallbacks,
    availability: _CorroborationAvailability,
    runtime: _CorroborationRuntime,
    hospital_table: str | None,
    *,
    source_stats_snapshot_json: str | None = None,
    captive_buildings_snapshot_json: str | None = None,
) -> None:
    """Analyze the staged address table and apply SQL corroboration across all shards."""
    ref_date = payer_corroboration_rust._semantic_reference_date()
    date_cutoffs = _CorroborationDateCutoffs(
        recent_cutoff_iso=payer_corroboration_rust._recent_cutoff_iso(ref_date),
        stale_primary_cutoff_iso=payer_corroboration_rust._stale_primary_cutoff_iso(ref_date),
        recent_12m_cutoff_iso=payer_corroboration_rust._recent_12m_cutoff_iso(ref_date),
        recent_6m_cutoff_iso=payer_corroboration_rust._recent_6m_cutoff_iso(ref_date),
    )

    async def _apply_shard(remainder: int) -> None:
        shard_config = _build_shard_sql_config(
            request,
            availability,
            runtime,
            hospital_table,
            remainder,
            date_cutoffs=date_cutoffs,
            source_stats_snapshot_json=source_stats_snapshot_json,
            captive_buildings_snapshot_json=captive_buildings_snapshot_json,
        )
        await callbacks.run_sql_phase(
            payer_corroboration.apply_payer_corroboration_shard_sql(
                request.db_schema, request.stage_table, runtime.corrob_table, config=shard_config
            ),
            context=request.context_by_key,
            run_id=request.run_id,
            phase="entity-address-unified applying payer corroboration",
            unit="shards",
            done=remainder,
            total=runtime.shards,
            message=f"applying payer corroboration shard {remainder + 1}/{runtime.shards}",
            emit_start=True,
            execute=partial(preparation_admission.tuned_status, statement_settings=_SHARD_STATEMENT_SETTINGS),
        )

    # The stage table has autovacuum off; without statistics a small refresh plans each shard for one row.
    await callbacks.run_sql_phase(
        f"ANALYZE {request.db_schema}.{request.stage_table};",
        context=request.context_by_key,
        run_id=request.run_id,
        phase="entity-address-unified analyzing corroboration stage",
        unit="tables",
        done=0,
        total=1,
        message="analyzing staged addresses before payer corroboration",
        emit_start=True,
        emit_done=True,
    )
    await _run_corroboration_shard_batches(runtime, callbacks, _apply_shard)


def _build_corroboration_runtime(
    stage_table: str,
    callbacks: PayerCorroborationCallbacks,
) -> _CorroborationRuntime:
    shards = callbacks.env_int(
        "HLTHPRT_ENTITY_ADDRESS_UNIFIED_EVIDENCE_SHARDS",
        callbacks.default_evidence_shards,
        minimum=1,
    )
    concurrency = min(
        callbacks.env_int(
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_EVIDENCE_CONCURRENCY",
            callbacks.default_evidence_concurrency,
            minimum=1,
        ),
        shards,
    )
    is_unlogged = callbacks.is_env_enabled("HLTHPRT_ENTITY_ADDRESS_UNIFIED_UNLOGGED_EVIDENCE_STAGE", True)
    return _CorroborationRuntime(
        shards=shards,
        concurrency=concurrency,
        is_unlogged=is_unlogged,
        corrob_table=payer_corroboration.payer_corroboration_table_name(stage_table),
        alias_table=payer_corroboration.corroboration_alias_table_name(stage_table),
    )


def _validate_phase_read_privileges(db_schema: str, availability: _CorroborationAvailability) -> None:
    if not availability.has_addr_canon_function:
        raise RuntimeError(
            f'V11 payer corroboration requires canonical V9 SQL functions "{db_schema}".addr_street_norm_v1 '
            f'and "{db_schema}".addr_unit_norm_v1 '
            "(apply migration 20261217120000_replay_address_canon_v9_and_evidence_match_v2)."
        )
    if getattr(availability, "source_stats_exists", False) and not availability.has_source_stats_table:
        raise RuntimeError(
            f'V11 payer corroboration cannot read "{db_schema}".address_corroboration_source_stats; '
            "grant SELECT privilege before running payer corroboration."
        )
    if getattr(availability, "captive_buildings_exists", False) and not getattr(
        availability, "has_captive_buildings_table", False
    ):
        raise RuntimeError(
            f'V14 payer corroboration cannot read "{db_schema}".address_corroboration_captive_buildings; '
            "grant SELECT privilege before running payer corroboration."
        )


async def _load_phase_snapshots(
    request: PayerCorroborationRequest,
    callbacks: PayerCorroborationCallbacks,
    availability,
    rust_binary,
) -> tuple[str | None, str | None]:
    is_partial = request.affected_group_table is not None
    if rust_binary is not None and not is_partial:
        if not getattr(availability, "source_stats_exists", False):
            if getattr(availability, "captive_buildings_exists", False):
                raise RuntimeError(
                    f'V14 payer corroboration found "{request.db_schema}".address_corroboration_captive_buildings '
                    f'without "{request.db_schema}".address_corroboration_source_stats.'
                )
            return None, None
        if payer_corroboration.SCORING_VERSION >= 14:
            if not getattr(availability, "has_source_stats_avg_other_col", False):
                raise RuntimeError(
                    f"Full V14 Rust corroboration requires source_avg_other_families on "
                    f'"{request.db_schema}".address_corroboration_source_stats.'
                )
            if not getattr(availability, "captive_buildings_exists", False):
                raise RuntimeError(
                    f'Full V14 Rust corroboration requires "{request.db_schema}".'
                    "address_corroboration_captive_buildings (apply migration 20261231020000)."
                )
        return None, None
    stats_snapshot_json, captive_snapshot_json = await _load_and_validate_calibration_snapshots(
        request.db_schema, availability, callbacks
    )
    if rust_binary is not None and is_partial and stats_snapshot_json is None:
        if availability.has_source_stats_table:
            raise RuntimeError(
                f'Partial Rust corroboration failed to snapshot "{request.db_schema}".'
                "address_corroboration_source_stats."
            )
        stats_snapshot_json = "[]"
        if captive_snapshot_json is None:
            captive_snapshot_json = "[]"
    return stats_snapshot_json, captive_snapshot_json


async def _enforce_virtual_only_stage_scores(
    request: PayerCorroborationRequest,
    availability: _CorroborationAvailability,
) -> None:
    """Force zero physical score and credits on every virtual-only stage row across all entity types."""
    if not getattr(availability, "has_stage_telehealth_only_col", False):
        return
    assignments = [
        "confidence_score = 0",
        "confidence_tier = 1",
        "distinct_payer_count = 0",
        "distinct_fhir_payer_count = 0",
        "distinct_mrf_only_payer_count = 0",
        "fhir_payer_credit = 0.0",
        "mrf_only_payer_credit = 0.0",
    ]
    diffs = [
        "confidence_score IS DISTINCT FROM 0",
        "confidence_tier IS DISTINCT FROM 1",
        "distinct_payer_count IS DISTINCT FROM 0",
    ]
    if getattr(availability, "has_global_logit_col", False):
        assignments.append("global_logit = -15.0")
        diffs.append("global_logit IS DISTINCT FROM -15.0")
    if getattr(availability, "has_payer_logits_col", False):
        assignments.append("payer_positive_logits = '{}'::jsonb")
        diffs.append("payer_positive_logits IS DISTINCT FROM '{}'::jsonb")
    await preparation_admission.tuned_status(
        f"UPDATE {request.db_schema}.{request.stage_table} SET {', '.join(assignments)} "
        f"WHERE COALESCE(is_telehealth_only, false) AND ({' OR '.join(diffs)});"
    )


async def _ensure_payer_logits_column(
    request: PayerCorroborationRequest,
    callbacks: PayerCorroborationCallbacks,
    availability: Any,
) -> Any:
    if not await callbacks.has_table_column(request.db_schema, request.stage_table, "payer_positive_logits"):
        await preparation_admission.stage_status(
            f"ALTER TABLE {request.db_schema}.{request.stage_table} ADD COLUMN payer_positive_logits jsonb"
        )
    if isinstance(availability, _CorroborationAvailability) and not availability.has_payer_logits_col:
        return replace(availability, has_payer_logits_col=True)
    return availability


async def run_payer_corroboration_phase(
    request: PayerCorroborationRequest,
    callbacks: PayerCorroborationCallbacks,
) -> None:
    """Compute building-level cross-payer corroboration and inverse-fanout confidence scores."""
    for ctx_key in (
        "payer_source_stats",
        "payer_source_stats_fitted",
        "payer_captive_buildings",
        "payer_captive_buildings_fitted",
    ):
        request.context_by_key.pop(ctx_key, None)
    if not DEFAULT_PAYER_CORROBORATION_ENABLED:
        return
    if not await callbacks.has_table_column(request.db_schema, request.stage_table, "distinct_payer_count"):
        return

    runtime = _build_corroboration_runtime(request.stage_table, callbacks)
    availability = await _resolve_corroboration_availability(request, callbacks)
    _validate_phase_read_privileges(request.db_schema, availability)
    rust_binary = _resolve_rust_binary(callbacks, availability, request.affected_group_table)
    stats_snapshot_json, captive_snapshot_json = await _load_phase_snapshots(
        request, callbacks, availability, rust_binary
    )
    # The weights belong to this address snapshot, including after a partial refresh or rollback.
    availability = await _ensure_payer_logits_column(request, callbacks, availability)
    if rust_binary is not None:
        rust_report = await _run_rust_corroboration(
            rust_binary,
            request,
            callbacks,
            availability,
            runtime,
            source_stats_snapshot_json=stats_snapshot_json,
            captive_buildings_snapshot_json=captive_snapshot_json,
        )
        if isinstance(rust_report, dict) and rust_report.get("deferred_score_table"):
            deferred_apply.register_deferred_score_owner(
                request.db_schema,
                str(rust_report["deferred_score_table"]),
                request.context_by_key,
                enforce_virtual_only=bool(rust_report.get("virtual_only_scores_enforced")),
            )
            return
        if not (isinstance(rust_report, dict) and rust_report.get("virtual_only_scores_enforced") is True):
            await _enforce_virtual_only_stage_scores(request, availability)
        return

    async with _office_alias_table(request, availability, runtime):
        await _run_sql_corroboration(
            request,
            callbacks,
            availability,
            runtime,
            source_stats_snapshot_json=stats_snapshot_json,
            captive_buildings_snapshot_json=captive_snapshot_json,
        )
    await _enforce_virtual_only_stage_scores(request, availability)


async def _run_sql_corroboration(
    request,
    callbacks,
    availability,
    runtime,
    *,
    source_stats_snapshot_json: str | None = None,
    captive_buildings_snapshot_json: str | None = None,
) -> None:
    hospital_table: str | None = None
    await preparation_admission.create_stage_sql(
        request.db_schema,
        runtime.corrob_table,
        payer_corroboration.prepare_payer_corroboration_table_sql(
            request.db_schema, runtime.corrob_table, unlogged=runtime.is_unlogged
        ),
        context=request.context_by_key,
        run_id=request.run_id,
        phase="entity-address-unified preparing payer corroboration",
        unit="tables",
        done=0,
        total=1,
        message="creating payer corroboration work table",
        emit_start=True,
        emit_done=True,
    )
    try:
        await _load_corroboration_pairs(request, callbacks, availability, runtime)
        if availability.has_overlay or availability.has_mrf_evidence:
            await _index_corroboration_pairs(request, callbacks, runtime)
        if availability.has_hospital:
            hospital_table = await _prepare_hospital_buildings(request, callbacks, availability, runtime)
        await _apply_corroboration_shards(
            request,
            callbacks,
            availability,
            runtime,
            hospital_table,
            source_stats_snapshot_json=source_stats_snapshot_json,
            captive_buildings_snapshot_json=captive_buildings_snapshot_json,
        )
    finally:
        if hospital_table is not None:
            await preparation_admission.drop_stage(request.db_schema, hospital_table)
        await preparation_admission.drop_stage(request.db_schema, runtime.corrob_table)
