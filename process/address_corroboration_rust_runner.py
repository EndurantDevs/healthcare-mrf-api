# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Native COPY + Rust streaming orchestrator for V5 address corroboration scoring."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import math
import os
import tempfile
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from db.connection import db
from process import address_corroboration_aliases as office_aliases
from process import address_corroboration_deferred_apply as deferred_apply
from process import address_corroboration_parallel_io as parallel_io
from process import address_corroboration_scoring as scoring
from process import entity_address_candidate_preparation as candidate_preparation
from process.ext.address_canon import CURRENT_ADDRESS_CANON_RULESET_VERSION

logger = logging.getLogger(__name__)

_DEFAULT_MIN_SCORER_THREADS = 8
_DEFAULT_MAX_SCORER_THREADS = 16
_DEFAULT_SAMPLE_MOD = 100
_DEFAULT_CLONE_MIN_PAIRS = 50

_SCORE_COLUMNS = (
    "location_key",
    "building_key",
    "distinct_payer_count",
    "distinct_fhir_payer_count",
    "distinct_mrf_only_payer_count",
    "fhir_payer_credit",
    "mrf_only_payer_credit",
    "is_hospital_facility",
    "min_payer_npi_location_count",
    "global_logit",
    "confidence_score",
    "confidence_tier",
    "payer_positive_logits",
)


@dataclass(frozen=True)
class RustScorerCommandConfig:
    """CLI inputs, outputs, and tuning options for ``address_corroboration_score``."""

    stage_path: Path
    work_dir: Path
    scores_out: Path | None = None
    fhir_path: Path | None = None
    fhir_sources_path: Path | None = None
    mrf_path: Path | None = None
    issuer_parents_path: Path | None = None
    hospitals_path: Path | None = None
    aliases_path: Path | None = None
    npi_taxonomy_path: Path | None = None
    credits_out: Path | None = None
    stats_out: Path | None = None
    stats_in: Path | None = None
    captive_buildings_in: Path | None = None
    recent_cutoff: str | None = None
    stale_primary_cutoff: str | None = None
    recent_12m_cutoff: str | None = None
    recent_6m_cutoff: str | None = None
    shards: int = 64
    sample_mod: int = 100
    clone_min_pairs: int = 50
    em_iters: int = 10
    threads: int = 8
    extra_stage_paths: tuple[Path, ...] = ()
    extra_fhir_paths: tuple[Path, ...] = ()
    extra_mrf_paths: tuple[Path, ...] = ()
    scores_shards_dir: Path | None = None


@dataclass(frozen=True)
class RustCorroborationConfig:
    """Schema availability and runtime knobs for Rust V5 corroboration execution."""

    has_overlay: bool
    has_source: bool
    has_dataset: bool
    has_eligible_column: bool
    has_overlay_premise: bool
    has_mrf_evidence: bool
    has_mrf_year: bool
    has_registry: bool
    has_hospital: bool
    alias_query: str
    overlay_table: str
    affected_group_table: str | None = None
    has_entity_subtype: bool = False
    archive_table: str | None = None
    has_overlay_published_at: bool = False
    has_dataset_acquisition_root: bool = False
    has_stage_second_line: bool = False
    has_overlay_second_line: bool = False
    has_mrf_second_line: bool = False
    has_hospital_second_line: bool = False
    has_npi_registry_dates: bool = False
    has_npi_taxonomy: bool = False
    has_first_party_operator_column: bool = False
    has_overlay_telehealth_only: bool = False
    has_stage_telehealth_only: bool = False
    shards: int = 64
    threads: int | None = None
    named_dataset_headers: tuple[scoring.EndpointDatasetHeader, ...] = ()
    is_fresh_stage: bool = False
    source_stats_snapshot_json: str | None = None
    captive_buildings_snapshot_json: str | None = None
    alias_config: office_aliases.AliasSqlConfig | None = None
    enforce_virtual_only_scores: bool = False
    defer_stage_rewrite: bool = False
    preexported_stage_paths: tuple[Path, ...] = ()
    preexported_stage_rows: int | None = None


def _coerce_semantic_date(raw_as_of: Any) -> date | None:
    if isinstance(raw_as_of, datetime):
        return raw_as_of.date()
    if isinstance(raw_as_of, date):
        return raw_as_of
    if isinstance(raw_as_of, str) and raw_as_of.strip():
        return date.fromisoformat(raw_as_of.strip())
    return None


def _semantic_reference_date(reference: date | None = None) -> date:
    if reference is not None:
        return reference
    source_query_var = getattr(candidate_preparation, "_SOURCE_QUERY", None)
    if source_query_var is not None:
        source_query = source_query_var.get()
        if (resolved := _coerce_semantic_date(getattr(source_query, "semantic_as_of", None))) is not None:
            return resolved
    current_fn = getattr(candidate_preparation, "current", None)
    if callable(current_fn):
        inputs = current_fn()
        if (resolved := _coerce_semantic_date(getattr(inputs, "semantic_as_of", None))) is not None:
            return resolved
    semantic_date = getattr(candidate_preparation, "semantic_as_of_date", None)
    if callable(semantic_date):
        if (resolved := _coerce_semantic_date(semantic_date())) is not None:
            return resolved
    return datetime.now(UTC).date()


def _recent_cutoff_iso(reference: date | None = None) -> str:
    ref = _semantic_reference_date(reference)
    return scoring.subtract_calendar_months(ref, scoring.RECENT_PRIMARY_LOOKBACK_MONTHS).isoformat()


def _stale_primary_cutoff_iso(reference: date | None = None) -> str:
    ref = _semantic_reference_date(reference)
    return scoring.subtract_calendar_months(ref, scoring.STALE_PRIMARY_LOOKBACK_MONTHS).isoformat()


def _recent_12m_cutoff_iso(reference: date | None = None) -> str:
    ref = _semantic_reference_date(reference)
    return scoring.subtract_calendar_months(ref, scoring.STALE_DOC_REVOKE_ESTABLISHED_MONTHS).isoformat()


def _recent_6m_cutoff_iso(reference: date | None = None) -> str:
    ref = _semantic_reference_date(reference)
    return scoring.subtract_calendar_months(ref, scoring.STALE_DOC_REVOKE_FRESH_MONTHS).isoformat()


def _resolve_rust_date_cutoffs(config: RustScorerCommandConfig) -> tuple[str, str, str | None, str | None]:
    ref = _semantic_reference_date()
    recent_cutoff = config.recent_cutoff or _recent_cutoff_iso(ref)
    stale_cutoff = config.stale_primary_cutoff or (
        scoring.subtract_calendar_months(date.fromisoformat(recent_cutoff), 36).isoformat()
        if config.recent_cutoff
        else _stale_primary_cutoff_iso(ref)
    )
    recent_12m_cutoff = config.recent_12m_cutoff or (None if config.recent_cutoff else _recent_12m_cutoff_iso(ref))
    recent_6m_cutoff = config.recent_6m_cutoff or (None if config.recent_cutoff else _recent_6m_cutoff_iso(ref))
    return recent_cutoff, stale_cutoff, recent_12m_cutoff, recent_6m_cutoff


def build_rust_scorer_command(binary: Path, config: RustScorerCommandConfig) -> list[str]:
    """Construct exact CLI arguments for ``address_corroboration_score``."""
    recent_cutoff, stale_cutoff, recent_12m_cutoff, recent_6m_cutoff = _resolve_rust_date_cutoffs(config)
    command_args = [
        str(binary),
        "--stage",
        str(config.stage_path),
    ]
    for extra_stage in config.extra_stage_paths:
        command_args.extend(("--stage", str(extra_stage)))
    command_args.extend(("--work-dir", str(config.work_dir)))
    if config.scores_shards_dir is not None:
        command_args.extend(("--scores-shards-dir", str(config.scores_shards_dir)))
    elif config.scores_out is not None:
        command_args.extend(("--scores-out", str(config.scores_out)))
    else:
        raise ValueError("RustScorerCommandConfig requires scores_out or scores_shards_dir")
    command_args.extend(
        (
            "--recent-cutoff",
            recent_cutoff,
            "--stale-primary-cutoff",
            stale_cutoff,
            "--shards",
            str(max(1, int(config.shards))),
            "--sample-mod",
            str(max(1, int(config.sample_mod))),
            "--clone-min-pairs",
            str(max(1, int(config.clone_min_pairs))),
            "--em-iters",
            str(max(1, int(config.em_iters))),
            "--threads",
            str(max(1, int(config.threads))),
        )
    )
    optional_flags = (
        ("--recent-12m-cutoff", recent_12m_cutoff),
        ("--recent-6m-cutoff", recent_6m_cutoff),
        ("--fhir", config.fhir_path),
        ("--fhir-sources", config.fhir_sources_path),
        ("--mrf", config.mrf_path),
        ("--issuer-parents", config.issuer_parents_path),
        ("--hospitals", config.hospitals_path),
        ("--credits-out", config.credits_out),
        ("--office-aliases", config.aliases_path),
        ("--npi-taxonomy", config.npi_taxonomy_path),
        ("--stats-out", config.stats_out),
        ("--stats-in", config.stats_in),
        ("--captive-buildings-in", config.captive_buildings_in),
    )
    for flag, flag_value in optional_flags:
        if flag_value is not None:
            command_args.extend((flag, str(flag_value)))
    for extra_fhir in config.extra_fhir_paths:
        command_args.extend(("--fhir", str(extra_fhir)))
    for extra_mrf in config.extra_mrf_paths:
        command_args.extend(("--mrf", str(extra_mrf)))
    return command_args


async def _copy_query_to_file(raw_conn: Any, query: str, output_path: Path) -> None:
    await raw_conn.copy_from_query(query, output=str(output_path), format="text")


async def _source_stats_column_set(database, db_schema: str) -> set[str]:
    column_rows = await database.all(
        """SELECT column_name FROM information_schema.columns
           WHERE table_schema=:schema AND table_name='address_corroboration_source_stats'""",
        schema=db_schema,
    )
    return {str(col_row[0]) for col_row in column_rows}


def _source_stats_extra_clauses(
    *,
    has_version_col: bool,
    has_v8_meta: bool,
    has_avg_other_col: bool = False,
) -> tuple[str, str, str]:
    extra_cols, extra_select, extra_update = "", "", ""
    if has_version_col:
        extra_cols += ", scoring_version"
        extra_select += ", scoring_version"
        extra_update += "scoring_version = EXCLUDED.scoring_version,\n            "
    if has_v8_meta:
        extra_cols += ", canonical_parent_key, covered_states, high_rho_peers"
        extra_select += (
            ", canonical_parent_key, "
            "CASE WHEN covered_states IS NULL THEN NULL::varchar(2)[] "
            "ELSE ARRAY(SELECT jsonb_array_elements_text(covered_states))::varchar(2)[] END, "
            "high_rho_peers"
        )
        extra_update += (
            "canonical_parent_key = EXCLUDED.canonical_parent_key,\n            "
            "covered_states = EXCLUDED.covered_states,\n            "
            "high_rho_peers = EXCLUDED.high_rho_peers,\n            "
        )
    if has_avg_other_col:
        extra_cols += ", source_avg_other_families"
        extra_select += ", source_avg_other_families"
        extra_update += "source_avg_other_families = EXCLUDED.source_avg_other_families,\n            "
    return extra_cols, extra_select, extra_update


async def _captive_buildings_table_exists(database, db_schema: str) -> bool:
    table_rows = await database.all(
        """SELECT table_name FROM information_schema.tables
           WHERE table_schema=:schema AND table_name='address_corroboration_captive_buildings'""",
        schema=db_schema,
    )
    return bool(table_rows)


def _validate_captive_publish_entries(entries: list[dict]) -> list[dict]:
    validated_entries: list[dict] = []
    seen_pairs: set[tuple[str, str]] = set()
    for entry in entries:
        version = entry.get("scoring_version")
        if isinstance(version, bool) or version != scoring.SCORING_VERSION:
            raise ValueError(f"Invalid scoring_version {version!r} in captive_buildings publish payload")
        bldg_key = entry.get("building_key")
        fam_key = entry.get("family_key")
        if (
            not isinstance(bldg_key, str)
            or not bldg_key.strip()
            or len(bldg_key) > 128
            or bldg_key.strip().startswith("uuid:")
        ):
            raise ValueError(f"Invalid captive building_key {bldg_key!r}")
        if not isinstance(fam_key, str) or not fam_key.strip() or len(fam_key) > 128:
            raise ValueError(f"Invalid captive family_key {fam_key!r}")
        pair = (bldg_key, fam_key)
        if pair in seen_pairs:
            raise ValueError(f"Duplicate captive building entry {pair!r}")
        seen_pairs.add(pair)
        kappa = entry.get("kappa_bldg")
        if isinstance(kappa, bool) or not isinstance(kappa, (int, float)) or not math.isfinite(float(kappa)):
            raise ValueError(f"Invalid captive kappa_bldg {kappa!r} for {pair!r}")
        if not (0.0 < float(kappa) <= 1.0):
            raise ValueError(f"Out-of-range captive kappa_bldg {kappa!r} for {pair!r}")
        validated_entries.append(entry)
    return validated_entries


async def publish_captive_buildings(
    database,
    db_schema: str,
    entries: list[dict],
    *,
    clear_when_empty: bool = False,
) -> None:
    """Replace V14 Route B captive buildings in the same cutover transaction as source stats."""
    if not await _captive_buildings_table_exists(database, db_schema):
        raise RuntimeError(
            f'"{db_schema}".address_corroboration_captive_buildings is required to publish '
            f"V{scoring.SCORING_VERSION} captive corroboration calibration."
        )
    if not entries:
        if clear_when_empty:
            await database.status(
                f'DELETE FROM "{db_schema}".address_corroboration_captive_buildings '
                "WHERE scoring_version = :scoring_version",
                scoring_version=scoring.SCORING_VERSION,
            )
        return
    validated_entries = _validate_captive_publish_entries(entries)
    await database.status(
        f"""
        WITH fitted AS (
          SELECT * FROM jsonb_to_recordset(CAST(:entries AS jsonb)) AS cb(
            scoring_version smallint, building_key varchar(128), family_key varchar(128),
            state_code varchar(2), n_family_npis integer, n_solo_npis integer,
            avg_other_families real, n_anchored integer, enrichment_ratio real, kappa_bldg real
          )
        ), retired AS (
          DELETE FROM "{db_schema}".address_corroboration_captive_buildings AS old
           WHERE old.scoring_version = :scoring_version
             AND NOT EXISTS (
                 SELECT 1 FROM fitted AS f
                  WHERE f.building_key = old.building_key AND f.family_key = old.family_key
             )
        )
        INSERT INTO "{db_schema}".address_corroboration_captive_buildings (
            scoring_version, building_key, family_key, state_code,
            n_family_npis, n_solo_npis, avg_other_families, n_anchored,
            enrichment_ratio, kappa_bldg, updated_at
        )
        SELECT scoring_version, building_key, family_key, COALESCE(state_code, ''),
               n_family_npis, n_solo_npis, avg_other_families, n_anchored,
               enrichment_ratio, kappa_bldg, now()
          FROM fitted
        ON CONFLICT (scoring_version, building_key, family_key) DO UPDATE SET
            state_code = EXCLUDED.state_code,
            n_family_npis = EXCLUDED.n_family_npis,
            n_solo_npis = EXCLUDED.n_solo_npis,
            avg_other_families = EXCLUDED.avg_other_families,
            n_anchored = EXCLUDED.n_anchored,
            enrichment_ratio = EXCLUDED.enrichment_ratio,
            kappa_bldg = EXCLUDED.kappa_bldg,
            updated_at = EXCLUDED.updated_at
        """,
        entries=json.dumps(validated_entries, allow_nan=False),
        scoring_version=scoring.SCORING_VERSION,
    )


def resolve_context_calibration_pair(context_by_key: dict) -> tuple[list[dict], list[dict]] | None:
    """Validate atomic V14 source-stats and captive-buildings pair before publishing either."""
    source_stats = context_by_key.get("payer_source_stats")
    is_fitted = context_by_key.get("payer_source_stats_fitted") is True
    captive_buildings = context_by_key.get("payer_captive_buildings")
    is_captive_fitted = context_by_key.get("payer_captive_buildings_fitted") is True
    if context_by_key.get("refresh_mode") == "provider-directory-partial":
        if source_stats is not None or is_fitted or captive_buildings is not None or is_captive_fitted:
            raise RuntimeError("Partial refresh must never publish or overwrite corroboration calibration stats.")
        return None
    if source_stats is None and not is_fitted and captive_buildings is None and not is_captive_fitted:
        return None
    if (
        not is_fitted
        or not isinstance(source_stats, list)
        or not is_captive_fitted
        or not isinstance(captive_buildings, list)
    ):
        raise RuntimeError(
            "Incomplete V14 calibration handoff: both payer_source_stats and "
            "payer_captive_buildings must be explicitly fitted lists."
        )
    validated_captive = _validate_captive_publish_entries(captive_buildings)
    return source_stats, validated_captive


async def publish_context_source_stats(database, db_schema: str, context_by_key: dict) -> None:
    """Publish atomic calibration weights and captive buildings from cutover context on authoritative full fits."""
    pair = resolve_context_calibration_pair(context_by_key)
    if pair is None:
        return
    source_stats, validated_captive = pair
    await publish_source_stats(database, db_schema, source_stats, clear_when_empty=True)
    await publish_captive_buildings(database, db_schema, validated_captive, clear_when_empty=True)


_MIN_ECHO_FAMILY_SCORING_VERSION = 11
_MIN_CAPTIVE_V14_SCORING_VERSION = 14


def _validate_source_stats_publish(
    db_schema: str,
    entries: list[dict],
    existing_columns: set[str],
) -> tuple[bool, bool, list[dict]]:
    """Validate version consistency and V11+/V14 metadata column compatibility before publishing stats."""
    version = entries[0].get("scoring_version")
    if any(entry.get("scoring_version") != version for entry in entries):
        raise ValueError("Mixed scoring versions in fitted weights")
    has_version_col = "scoring_version" in existing_columns
    has_v8_meta = {"canonical_parent_key", "covered_states", "high_rho_peers"}.issubset(existing_columns)
    if has_version_col and version is None:
        raise ValueError("Missing scoring version in fitted weights")
    if version is not None and (isinstance(version, bool) or not isinstance(version, int)):
        raise ValueError(f"Invalid scoring version {version!r} in fitted weights")
    if has_version_col and version is not None:
        if version < scoring.SCORING_VERSION:
            raise ValueError(
                f"Refusing to publish stale scoring version {version} into versioned "
                f'"{db_schema}".address_corroboration_source_stats requiring {scoring.SCORING_VERSION}'
            )
        if version > scoring.SCORING_VERSION:
            raise ValueError(
                f"Refusing to publish unsupported scoring version {version} into versioned "
                f'"{db_schema}".address_corroboration_source_stats requiring {scoring.SCORING_VERSION}'
            )
    if version is not None and version >= _MIN_ECHO_FAMILY_SCORING_VERSION:
        if not has_version_col:
            raise ValueError(
                f'"{db_schema}".address_corroboration_source_stats lacks required scoring_version column for V{version}'
            )
        if not has_v8_meta:
            raise ValueError(
                f'"{db_schema}".address_corroboration_source_stats lacks required V11 echo-family metadata columns'
            )
        if version >= _MIN_CAPTIVE_V14_SCORING_VERSION and "source_avg_other_families" not in existing_columns:
            raise ValueError(
                f'"{db_schema}".address_corroboration_source_stats lacks required V14 source_avg_other_families column'
            )
        for entry in entries:
            peers = entry.get("high_rho_peers")
            if not isinstance(peers, dict) or not isinstance(peers.get("_family"), str) or not peers["_family"].strip():
                raise ValueError(
                    f"V11 source-stats publication requires non-empty '_family' in high_rho_peers "
                    f"for {entry.get('parent_key')!r}"
                )
    filtered_entries = entries if has_v8_meta else [entry for entry in entries if not entry.get("canonical_parent_key")]
    return has_version_col, has_v8_meta, filtered_entries


async def publish_source_stats(
    database,
    db_schema: str,
    entries: list[dict],
    *,
    clear_when_empty: bool = False,
) -> None:
    """Replace the full fit in the transaction that publishes its addresses."""
    if not entries:
        if clear_when_empty:
            await database.status(f'DELETE FROM "{db_schema}".address_corroboration_source_stats')
        return
    # Legacy fits are safe only on tables that do not label weights by version.
    existing_columns = await _source_stats_column_set(database, db_schema)
    has_version_col, has_v8_meta, filtered_entries = _validate_source_stats_publish(
        db_schema, entries, existing_columns
    )
    if not filtered_entries:
        return
    has_avg_other_col = "source_avg_other_families" in existing_columns
    extra_cols, extra_select, extra_update = _source_stats_extra_clauses(
        has_version_col=has_version_col,
        has_v8_meta=has_v8_meta,
        has_avg_other_col=has_avg_other_col,
    )
    # An absent source uses the default reliability in Rust. Leaving its old
    # weight behind would give the next partial refresh a different model.
    await database.status(
        f"""
        WITH fitted AS (
          SELECT * FROM jsonb_to_recordset(CAST(:entries AS jsonb)) AS s(
            channel char(1), parent_key varchar(128), n_npis bigint, avg_locs_per_npi real,
            p real, q real, llr_pos real, llr_neg real, scoring_version smallint,
            canonical_parent_key varchar(128), covered_states jsonb, high_rho_peers jsonb,
            source_avg_other_families real
          )
        ), retired AS (
          DELETE FROM "{db_schema}".address_corroboration_source_stats old
           WHERE NOT EXISTS (SELECT FROM fitted f WHERE f.channel=old.channel AND f.parent_key=old.parent_key)
        )
        INSERT INTO "{db_schema}".address_corroboration_source_stats (
            channel, parent_key, n_npis, avg_locs_per_npi,
            sensitivity_p, false_positive_q, llr_pos, llr_neg, updated_at{extra_cols}
        )
        SELECT channel, parent_key, n_npis, avg_locs_per_npi, p, q, llr_pos, llr_neg, now(){extra_select}
          FROM fitted
        ON CONFLICT (channel, parent_key) DO UPDATE SET
            {extra_update}n_npis = EXCLUDED.n_npis,
            avg_locs_per_npi = EXCLUDED.avg_locs_per_npi,
            sensitivity_p = EXCLUDED.sensitivity_p,
            false_positive_q = EXCLUDED.false_positive_q,
            llr_pos = EXCLUDED.llr_pos,
            llr_neg = EXCLUDED.llr_neg,
            updated_at = EXCLUDED.updated_at
        """,
        entries=json.dumps(filtered_entries, allow_nan=False),
    )


def _fhir_overlay_export_config(config: RustCorroborationConfig) -> scoring.FhirOverlayExportConfig:
    return scoring.FhirOverlayExportConfig(
        has_dataset_table=config.has_dataset,
        has_source_table=config.has_source,
        has_overlay_premise_key=config.has_overlay_premise,
        affected_group_table=config.affected_group_table,
        overlay_table=config.overlay_table,
        has_overlay_published_at=config.has_overlay_published_at,
        has_dataset_acquisition_root=config.has_dataset_acquisition_root,
        has_second_line_column=config.has_overlay_second_line,
        has_overlay_telehealth_only=config.has_overlay_telehealth_only,
        named_dataset_headers=config.named_dataset_headers,
    )


async def _execute_rust_scorer(command_args: list[str]) -> bytes:
    proc = await asyncio.create_subprocess_exec(
        *command_args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout_bytes, stderr_bytes = await proc.communicate()
    except BaseException:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
        raise
    stderr_text = stderr_bytes.decode("utf-8", errors="replace").strip()
    if proc.returncode != 0:
        raise RuntimeError(f"Rust V5 corroboration scorer failed (rc={proc.returncode}): {stderr_text}")
    if stderr_text:
        logger.info("Rust V5 corroboration scorer: %s", stderr_text.splitlines()[-1])
    return stdout_bytes


_SCORER_CAPABILITIES_CACHE: dict[tuple[str, int, int], frozenset[str]] = {}


async def probe_rust_scorer_capabilities(binary: Path) -> frozenset[str]:
    """Return optional subcommand capabilities advertised by ``binary --capabilities``."""
    try:
        stat = binary.stat()
    except OSError:
        return frozenset()
    cache_key = (str(binary.resolve()), int(stat.st_mtime_ns), int(stat.st_size))
    cached = _SCORER_CAPABILITIES_CACHE.get(cache_key)
    if cached is not None:
        return cached
    try:
        stdout = await asyncio.wait_for(_execute_rust_scorer([str(binary), "--capabilities"]), timeout=5)
    except OSError, RuntimeError, TimeoutError:
        caps: frozenset[str] = frozenset()
    else:
        caps = frozenset(
            token.strip() for token in stdout.decode("utf-8", errors="replace").split(",") if token.strip()
        )
    _SCORER_CAPABILITIES_CACHE[cache_key] = caps
    return caps


async def _require_scorer_protocol(binary: Path) -> None:
    diagnostic = (
        f"{binary} must support address-corroboration/10. Rebuild the Rust scorer or set "
        f"{scoring.RUST_SCORER_BIN_ENV} to a compatible executable."
    )
    try:
        stdout = await asyncio.wait_for(_execute_rust_scorer([str(binary), "--protocol-version"]), timeout=5)
    except (OSError, RuntimeError, TimeoutError) as exc:
        raise RuntimeError(diagnostic) from exc
    if stdout != b"address-corroboration/10\n":
        raise RuntimeError(diagnostic)


def _require_nonneg_int_field(report: dict[str, Any], field_name: str, context: str) -> int:
    """Return a validated nonnegative integer field from the scorer report or fail closed."""
    val = report.get(field_name)
    if isinstance(val, bool) or not isinstance(val, int) or val < 0:
        raise RuntimeError(f"{context} missing or invalid nonnegative integer field {field_name!r}: {val!r}.")
    return val


def _require_scoring_version(report: dict[str, Any], binary: Path, *, expected_mode: str | None = None) -> None:
    """Refuse scores written by a scorer built for another formula, identity, mode, or canon ruleset."""
    checks = (
        ("scoring_version", scoring.SCORING_VERSION),
        ("building_identity_version", scoring.BUILDING_IDENTITY_VERSION),
        ("canon_ruleset_version", CURRENT_ADDRESS_CANON_RULESET_VERSION),
    )
    for field_name, expected in checks:
        found = report.get(field_name)
        if found != expected:
            raise RuntimeError(
                f"{binary} wrote {field_name} {found}, expected {expected}. Rebuild the Rust scorer "
                f"or set {scoring.RUST_SCORER_BIN_ENV} to a compatible executable."
            )
    if expected_mode is not None and report.get("calibration_mode") != expected_mode:
        raise RuntimeError(
            f"{binary} wrote calibration_mode {report.get('calibration_mode')!r}, expected {expected_mode!r}."
        )
    if expected_mode == "fitted" and not isinstance(report.get("captive_buildings"), list):
        raise RuntimeError(
            f"{binary} fitted report missing required 'captive_buildings' list: {report.get('captive_buildings')!r}."
        )
    total_in = _require_nonneg_int_field(report, "total_stage_rows_in", str(binary))
    total_out = _require_nonneg_int_field(report, "total_stage_rows", str(binary))
    total_skipped = _require_nonneg_int_field(report, "stage_rows_skipped", str(binary))
    accounted = total_out + total_skipped
    if accounted != total_in:
        raise RuntimeError(f"{binary} stage row accounting mismatch: {accounted} accounted != {total_in} input rows.")


async def _apply_scores_to_stage(
    raw_conn: Any,
    db_schema: str,
    stage_table: str,
    scores_out: Path,
    *,
    expected_rows: int,
) -> None:
    load_table = scoring.score_load_table_name(stage_table)
    async with raw_conn.transaction():
        await raw_conn.execute(scoring.prepare_score_load_table_sql("pg_temp", load_table))
        status = await raw_conn.copy_to_table(
            load_table, schema_name="pg_temp", columns=_SCORE_COLUMNS, source=str(scores_out), format="text"
        )
        if status != f"COPY {expected_rows}":
            raise RuntimeError(f"Corroboration score count differs: expected {expected_rows}, received {status}")
        await raw_conn.execute(f'ANALYZE pg_temp."{load_table}"')
        await raw_conn.execute(
            scoring.apply_score_load_table_sql(
                db_schema, stage_table, load_table, load_schema="pg_temp", has_payer_logits_column=True
            )
        )


def _default_scorer_threads() -> int:
    return max(
        _DEFAULT_MIN_SCORER_THREADS,
        min(_DEFAULT_MAX_SCORER_THREADS, os.cpu_count() or _DEFAULT_MIN_SCORER_THREADS),
    )


def _require_export_accounting(report: dict[str, Any], manifest: parallel_io.CorroborationExportManifest) -> None:
    """Verify PostgreSQL COPY export totals match the Rust scorer's required input row counts."""
    checks: list[tuple[str, str, int | None]] = [
        ("stage", "total_stage_rows_in", manifest.stage_rows),
        ("fhir", "total_fhir_rows_in", manifest.fhir_rows),
        ("mrf", "total_mrf_rows_in", manifest.mrf_rows),
    ]
    for stream_name, field_name, exported_count in checks:
        if exported_count is None:
            continue
        observed = _require_nonneg_int_field(report, field_name, f"Corroboration {stream_name} export accounting")
        if observed != exported_count:
            raise RuntimeError(
                f"Corroboration {stream_name} export accounting mismatch: "
                f"PostgreSQL exported {exported_count} rows, scorer ingested {observed}."
            )


def _unlink_exported_inputs(manifest: parallel_io.CorroborationExportManifest) -> None:
    """Release temporary export TSVs once Rust scoring completes and before PostgreSQL reload."""
    all_inputs = (*manifest.stage_paths, *manifest.fhir_paths, *manifest.mrf_paths)
    if manifest.npi_taxonomy_path is not None:
        all_inputs = (*all_inputs, manifest.npi_taxonomy_path)
    for file_path in all_inputs:
        with contextlib.suppress(OSError):
            file_path.unlink(missing_ok=True)


def _build_scorer_config_from_manifest(
    manifest: parallel_io.CorroborationExportManifest,
    temp_dir: Path,
    config: RustCorroborationConfig,
    *,
    use_sharded_scores: bool,
    stats_in_path: Path | None = None,
    captive_buildings_in_path: Path | None = None,
) -> tuple[RustScorerCommandConfig, Path, Path | None, Path | None]:
    worker_threads = config.threads or _default_scorer_threads()
    is_partial = bool(config.affected_group_table)
    sample_mod = max(1, _DEFAULT_SAMPLE_MOD)
    clone_min = max(1, _DEFAULT_CLONE_MIN_PAIRS)
    ref = _semantic_reference_date()
    stats_out = temp_dir / "stats.json"
    scores_shards_dir = (temp_dir / "scores_shards") if use_sharded_scores else None
    scores_out = None if use_sharded_scores else (temp_dir / "scores.tsv")
    shards = max(1, min(64, max(16, worker_threads) if is_partial else config.shards))
    cmd_config = RustScorerCommandConfig(
        stage_path=manifest.stage_paths[0],
        extra_stage_paths=manifest.stage_paths[1:],
        work_dir=temp_dir / "shards",
        scores_out=scores_out,
        scores_shards_dir=scores_shards_dir,
        fhir_path=manifest.fhir_paths[0] if manifest.fhir_paths else None,
        extra_fhir_paths=manifest.fhir_paths[1:],
        fhir_sources_path=manifest.fhir_sources_path,
        mrf_path=manifest.mrf_paths[0] if manifest.mrf_paths else None,
        extra_mrf_paths=manifest.mrf_paths[1:],
        issuer_parents_path=manifest.issuer_parents_path,
        hospitals_path=manifest.hospitals_path,
        aliases_path=manifest.aliases_path,
        npi_taxonomy_path=manifest.npi_taxonomy_path,
        stats_out=stats_out,
        stats_in=stats_in_path,
        captive_buildings_in=captive_buildings_in_path,
        recent_cutoff=_recent_cutoff_iso(ref),
        stale_primary_cutoff=_stale_primary_cutoff_iso(ref),
        recent_12m_cutoff=_recent_12m_cutoff_iso(ref),
        recent_6m_cutoff=_recent_6m_cutoff_iso(ref),
        shards=shards,
        sample_mod=sample_mod,
        clone_min_pairs=clone_min,
        threads=worker_threads,
    )
    return cmd_config, stats_out, scores_out, scores_shards_dir


def _load_stats_report_sync(stats_out: Path) -> dict[str, Any]:
    return json.loads(stats_out.read_text(encoding="utf-8"))


async def _write_pinned_calibration_files(
    work_dir: Path, config: RustCorroborationConfig
) -> tuple[Path | None, Path | None]:
    if config.source_stats_snapshot_json is None:
        return None, None
    stats_in_path = work_dir / "stats_in.json"
    await asyncio.to_thread(stats_in_path.write_text, config.source_stats_snapshot_json, "utf-8")
    captive_in_path: Path | None = None
    if config.captive_buildings_snapshot_json is not None:
        captive_in_path = work_dir / "captive_in.json"
        await asyncio.to_thread(captive_in_path.write_text, config.captive_buildings_snapshot_json, "utf-8")
    return stats_in_path, captive_in_path


async def _apply_rust_score_files(
    database: Any,
    db_schema: str,
    stage_table: str,
    score_files: tuple[Path, ...],
    *,
    expected_rows: int,
    config: RustCorroborationConfig,
) -> parallel_io.ScoreApplyOutcome:
    if config.defer_stage_rewrite and config.is_fresh_stage and config.affected_group_table is None:
        deferred = await deferred_apply.prepare_deferred_scores_fast(
            database,
            db_schema,
            stage_table,
            score_files,
            expected_rows=expected_rows,
            enforce_virtual_only=config.enforce_virtual_only_scores,
        )
        if deferred is not None:
            return deferred
    return await parallel_io.apply_scores_to_stage_fast(
        database,
        db_schema,
        stage_table,
        score_files,
        expected_rows=expected_rows,
        is_fresh_stage=config.is_fresh_stage,
        affected_group_table=config.affected_group_table,
        enforce_virtual_only=config.enforce_virtual_only_scores,
    )


def _resolve_score_files(scores_shards_dir: Path | None, scores_out: Path | None) -> tuple[Path, ...]:
    if scores_shards_dir is not None:
        return tuple(sorted(scores_shards_dir.glob("scores_*.tsv")))
    assert scores_out is not None
    return (scores_out,)


async def run_rust_payer_corroboration(
    binary: Path,
    db_schema: str,
    stage_table: str,
    config: RustCorroborationConfig,
    *,
    database: Any | None = None,
    temp_dir: Path | str | None = None,
) -> dict[str, Any]:
    """Score and update the caller's candidate using its database pool and optional pinned calibration."""
    if database is None:
        database = db
    if config.affected_group_table is not None and config.source_stats_snapshot_json is None:
        raise RuntimeError("Partial Rust corroboration requires an explicit pinned source_stats_snapshot_json.")
    await _require_scorer_protocol(binary)
    alias_rust_binary = binary if "resolve-aliases" in await probe_rust_scorer_capabilities(binary) else None
    with tempfile.TemporaryDirectory(prefix="v5-corrob-", dir=temp_dir) as temp_dir_str:
        work_dir = Path(temp_dir_str)
        stats_in_path, captive_in_path = await _write_pinned_calibration_files(work_dir, config)
        manifest = await parallel_io.export_corroboration_inputs_fast(
            database,
            db_schema,
            stage_table,
            config,
            _fhir_overlay_export_config(config),
            work_dir,
            rust_binary=alias_rust_binary,
        )
        cmd_config, stats_out, scores_out, scores_shards_dir = _build_scorer_config_from_manifest(
            manifest,
            work_dir,
            config,
            use_sharded_scores=True,
            stats_in_path=stats_in_path,
            captive_buildings_in_path=captive_in_path,
        )
        await _execute_rust_scorer(build_rust_scorer_command(binary, cmd_config))
        report = await asyncio.to_thread(_load_stats_report_sync, stats_out)
        expected_mode = "pinned" if stats_in_path is not None else "fitted"
        _require_scoring_version(report, binary, expected_mode=expected_mode)
        _require_export_accounting(report, manifest)
        _unlink_exported_inputs(manifest)
        score_files = _resolve_score_files(scores_shards_dir, scores_out)
        apply_outcome = await _apply_rust_score_files(
            database,
            db_schema,
            stage_table,
            score_files,
            expected_rows=int(report["total_stage_rows"]),
            config=config,
        )
        if apply_outcome.virtual_only_scores_enforced:
            report["virtual_only_scores_enforced"] = True
        if apply_outcome.deferred_score_table:
            report["deferred_score_table"] = apply_outcome.deferred_score_table
        return report
