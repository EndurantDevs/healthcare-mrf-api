# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Population-weighted hospital rate quality and pricing methodology auditor."""

from __future__ import annotations

import asyncio
import hashlib
import math
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from sqlalchemy import text

from process.hospital_pricing_catalog import HospitalPricingSourceUnavailableError, round_metric
from process.hospital_pricing_metros import US_STATE_CODES_51, HospitalGeoProfile

DEFAULT_MAX_FACT_BLOCKS_PER_VERSION = 8
_FACT_BATCH_BLOCKS = 256
_KNOWN_METHODOLOGIES = frozenset({"fee schedule", "case rate", "percent of total billed charges", "per diem", "other"})


@dataclass(slots=True)
class QualityAccumulator:
    """Weighted rate-quality metric counters across decoded fact blocks."""

    hospitals: int = 0
    total_negotiated_rates: int = 0
    weighted_rows: float = 0.0
    actionable_dollar: float = 0.0
    percentage_only: float = 0.0
    algorithm_only: float = 0.0
    other_or_unpriced: float = 0.0
    has_percentage: float = 0.0
    has_algorithm: float = 0.0
    plan_missing: float = 0.0
    estimated_amount: float = 0.0
    non_dollar: float = 0.0
    non_dollar_with_estimate: float = 0.0
    cms_v3_median: float = 0.0
    cms_v3_percentile: float = 0.0
    cms_v3_allowed_count: float = 0.0

    def add_scaled(self, sample: QualityAccumulator, weight: float) -> None:
        """Merge one version's raw counts scaled by its population weight."""
        self.weighted_rows += sample.weighted_rows * weight
        self.actionable_dollar += sample.actionable_dollar * weight
        self.percentage_only += sample.percentage_only * weight
        self.algorithm_only += sample.algorithm_only * weight
        self.other_or_unpriced += sample.other_or_unpriced * weight
        self.has_percentage += sample.has_percentage * weight
        self.has_algorithm += sample.has_algorithm * weight
        self.plan_missing += sample.plan_missing * weight
        self.estimated_amount += sample.estimated_amount * weight
        self.non_dollar += sample.non_dollar * weight
        self.non_dollar_with_estimate += sample.non_dollar_with_estimate * weight
        self.cms_v3_median += sample.cms_v3_median * weight
        self.cms_v3_percentile += sample.cms_v3_percentile * weight
        self.cms_v3_allowed_count += sample.cms_v3_allowed_count * weight


@dataclass(frozen=True, slots=True)
class VersionAuditProfile:
    """Distinct published version metadata for population-weighted quality auditing."""

    version_id: str
    source_format: str
    payer_charge_count: int
    fact_block_count: int
    primary_state: str | None
    has_packed_root: bool = True


@dataclass(frozen=True, slots=True)
class _AuditSamplingStats:
    mode: str
    versions_audited: int
    versions_total: int
    fact_rows_audited: int
    max_blocks_per_version: int


@dataclass(slots=True)
class _QualityRollup:
    national: QualityAccumulator
    buckets_by_format: dict[str, QualityAccumulator]
    buckets_by_state: dict[str, QualityAccumulator]
    buckets_by_methodology: dict[str, QualityAccumulator]


def _is_populated_text(raw_field: object) -> bool:
    if raw_field is None:
        return False
    if isinstance(raw_field, str):
        return bool(raw_field.strip())
    return True


def _is_positive_amount(raw_field: object) -> bool:
    if raw_field is None or isinstance(raw_field, bool):
        return False
    if isinstance(raw_field, (int, float, Decimal)):
        parsed = float(raw_field)
    elif isinstance(raw_field, str):
        stripped = raw_field.strip()
        if not stripped:
            return False
        try:
            parsed = float(stripped)
        except ValueError:
            return False
    else:
        return False
    return math.isfinite(parsed) and parsed > 0.0


def normalize_methodology(raw_methodology: object) -> str:
    """Normalize a CMS pricing methodology label into canonical reporting buckets."""
    if not isinstance(raw_methodology, str):
        return "unspecified"
    cleaned = " ".join(raw_methodology.strip().lower().split())
    if not cleaned:
        return "unspecified"
    return cleaned if cleaned in _KNOWN_METHODOLOGIES else "other"


def stratified_fact_block_samples(
    version_id: str,
    fact_block_count: int,
    max_blocks_per_version: int,
) -> tuple[tuple[int, int], ...]:
    """Return deterministic hash-stratified (block_ordinal, stratum_size) pairs."""
    if fact_block_count <= 0:
        return ()
    if max_blocks_per_version <= 0 or fact_block_count <= max_blocks_per_version:
        return tuple((ordinal, 1) for ordinal in range(fact_block_count))
    samples: list[tuple[int, int]] = []
    for stratum in range(max_blocks_per_version):
        start = (stratum * fact_block_count) // max_blocks_per_version
        stop = ((stratum + 1) * fact_block_count) // max_blocks_per_version
        stratum_len = stop - start
        digest = hashlib.sha256(f"{version_id}:{stratum}".encode("utf-8")).digest()
        offset = int.from_bytes(digest[:4], "big") % stratum_len
        samples.append((start + offset, stratum_len))
    return tuple(samples)


def stratified_fact_block_ordinals(
    version_id: str,
    fact_block_count: int,
    max_blocks_per_version: int,
) -> tuple[int, ...]:
    """Return deterministic hash-stratified block_kind=2 ordinals avoiding stride aliasing."""
    return tuple(
        ordinal
        for ordinal, _stratum_len in stratified_fact_block_samples(version_id, fact_block_count, max_blocks_per_version)
    )


def compute_state_quality_score(bucket: QualityAccumulator) -> float | None:
    """Compute the CMS-2026-aligned smooth 0-100 hospital rate quality score."""
    if bucket.weighted_rows <= 0:
        return None
    actionable_dollar = bucket.actionable_dollar / bucket.weighted_rows
    plan_missing = bucket.plan_missing / bucket.weighted_rows
    cms_v3_percentile = bucket.cms_v3_percentile / bucket.weighted_rows
    raw_score = (0.45 * actionable_dollar + 0.25 * (1.0 - plan_missing) + 0.30 * cms_v3_percentile) * 100.0
    return round(max(0.0, min(100.0, raw_score)), 1)


def deduplicate_version_profiles(profiles: Sequence[HospitalGeoProfile]) -> list[VersionAuditProfile]:
    """Collapse multi-campus bindings to distinct published versions with modal primary state."""
    profiles_by_version: dict[str, list[HospitalGeoProfile]] = {}
    for profile in profiles:
        profiles_by_version.setdefault(profile.version_id, []).append(profile)
    version_profiles: list[VersionAuditProfile] = []
    for version_id in sorted(profiles_by_version):
        group = profiles_by_version[version_id]
        state_counts = Counter(member.state for member in group if member.state in US_STATE_CODES_51)
        primary_state = min(state_counts, key=lambda code: (-state_counts[code], code)) if state_counts else None
        representative = group[0]
        version_profiles.append(
            VersionAuditProfile(
                version_id=version_id,
                source_format=representative.source_format,
                payer_charge_count=representative.payer_charge_count,
                fact_block_count=representative.fact_block_count,
                primary_state=primary_state,
                has_packed_root=all(member.has_packed_root for member in group),
            )
        )
    return version_profiles


def _accumulate_single_fact(bucket: QualityAccumulator, fact_entry: Mapping[str, Any]) -> None:
    has_dollar = _is_positive_amount(fact_entry.get("negotiated_dollar"))
    has_pct = _is_positive_amount(fact_entry.get("negotiated_percentage"))
    has_algo = _is_populated_text(fact_entry.get("negotiated_algorithm"))
    has_est = _is_positive_amount(fact_entry.get("estimated_amount"))
    bucket.weighted_rows += 1.0
    if has_dollar:
        bucket.actionable_dollar += 1.0
    elif has_pct:
        bucket.percentage_only += 1.0
    elif has_algo:
        bucket.algorithm_only += 1.0
    else:
        bucket.other_or_unpriced += 1.0
    if not has_dollar:
        bucket.non_dollar += 1.0
        if has_est:
            bucket.non_dollar_with_estimate += 1.0
    if has_pct:
        bucket.has_percentage += 1.0
    if has_algo:
        bucket.has_algorithm += 1.0
    if not _is_populated_text(fact_entry.get("plan_name")):
        bucket.plan_missing += 1.0
    if has_est:
        bucket.estimated_amount += 1.0
    if _is_positive_amount(fact_entry.get("median_amount")):
        bucket.cms_v3_median += 1.0
    if _is_positive_amount(fact_entry.get("percentile_10")) and _is_positive_amount(fact_entry.get("percentile_90")):
        bucket.cms_v3_percentile += 1.0
    if _is_populated_text(fact_entry.get("allowed_count")):
        bucket.cms_v3_allowed_count += 1.0


def tally_fact_entries(
    fact_entries: Sequence[Mapping[str, Any]],
) -> tuple[QualityAccumulator, dict[str, QualityAccumulator]]:
    """Tally unweighted quality and methodology counters for one batch of decoded facts."""
    overall = QualityAccumulator()
    buckets_by_methodology: dict[str, QualityAccumulator] = {}
    for fact_entry in fact_entries:
        methodology = normalize_methodology(fact_entry.get("methodology"))
        method_bucket = buckets_by_methodology.setdefault(methodology, QualityAccumulator())
        _accumulate_single_fact(overall, fact_entry)
        _accumulate_single_fact(method_bucket, fact_entry)
    return overall, buckets_by_methodology


def _share(numerator: float, denominator: float) -> float | None:
    if denominator <= 0:
        return None
    return round_metric(numerator / denominator, 4)


async def _fetch_fact_block_batch(
    session: Any,
    db_schema: str,
    block_pairs: Sequence[tuple[str, int]],
) -> list[Mapping[str, Any]]:
    if not block_pairs:
        return []
    query = text(
        f"""SELECT blk.version_id, blk.block_ordinal, blk.payload
            FROM unnest(
                CAST(:version_ids AS varchar[]),
                CAST(:block_ordinals AS bigint[])
            ) AS req(version_id, block_ordinal)
            JOIN "{db_schema}"."hospital_price_data_block" AS blk
              ON blk.version_id = req.version_id
             AND blk.block_kind = 2
             AND blk.block_ordinal = req.block_ordinal
            ORDER BY blk.version_id, blk.block_ordinal"""
    )
    block_records = (
        (
            await session.execute(
                query,
                {
                    "version_ids": [pair[0] for pair in block_pairs],
                    "block_ordinals": [pair[1] for pair in block_pairs],
                },
            )
        )
        .mappings()
        .all()
    )
    return list(block_records)


def _decode_fact_batch(
    native_module: Any,
    block_records: Sequence[Mapping[str, Any]],
    stratum_size_by_pair: Mapping[tuple[str, int], int],
) -> tuple[dict[str, QualityAccumulator], dict[str, dict[str, QualityAccumulator]], dict[str, int], int]:
    overall_by_version: dict[str, QualityAccumulator] = {}
    methods_by_version: dict[str, dict[str, QualityAccumulator]] = {}
    decoded_blocks_by_version: dict[str, int] = {}
    audited_rows = 0
    for block_record in block_records:
        version_id = str(block_record["version_id"])
        block_ordinal = int(block_record["block_ordinal"])
        try:
            decoded_facts = native_module.hospital_price_decode_fact_block(bytes(block_record["payload"]))
        except Exception as exc:
            raise HospitalPricingSourceUnavailableError(
                f"Failed to decode hospital fact block {version_id}:{block_ordinal}"
            ) from exc
        if not decoded_facts:
            raise HospitalPricingSourceUnavailableError(
                f"Sampled hospital fact block {version_id}:{block_ordinal} decoded zero rows"
            )
        stratum_weight = float(stratum_size_by_pair.get((version_id, block_ordinal), 1))
        decoded_blocks_by_version[version_id] = decoded_blocks_by_version.get(version_id, 0) + 1
        audited_rows += len(decoded_facts)
        block_overall, block_methods_by_name = tally_fact_entries(decoded_facts)
        overall_by_version.setdefault(version_id, QualityAccumulator()).add_scaled(block_overall, stratum_weight)
        version_methods_by_name = methods_by_version.setdefault(version_id, {})
        for method_name, method_sample in block_methods_by_name.items():
            version_methods_by_name.setdefault(method_name, QualityAccumulator()).add_scaled(
                method_sample, stratum_weight
            )
    return overall_by_version, methods_by_version, decoded_blocks_by_version, audited_rows


async def _collect_stratified_fact_samples(
    session: Any,
    db_schema: str,
    planned_pairs: Sequence[tuple[str, int]],
    stratum_size_by_pair: Mapping[tuple[str, int], int],
    native_module: Any,
) -> tuple[dict[str, QualityAccumulator], dict[str, dict[str, QualityAccumulator]], dict[str, int], int]:
    overall_by_version: dict[str, QualityAccumulator] = {}
    methods_by_version: dict[str, dict[str, QualityAccumulator]] = {}
    decoded_blocks_by_version: dict[str, int] = {}
    fact_rows_audited = 0
    for offset in range(0, len(planned_pairs), _FACT_BATCH_BLOCKS):
        batch_pairs = planned_pairs[offset : offset + _FACT_BATCH_BLOCKS]
        block_records = await _fetch_fact_block_batch(session, db_schema, batch_pairs)
        fetched_pairs = {(str(rec["version_id"]), int(rec["block_ordinal"])) for rec in block_records}
        if not set(batch_pairs).issubset(fetched_pairs):
            raise HospitalPricingSourceUnavailableError(
                "Sampled hospital_price_data_block fact blocks are missing from packed storage"
            )
        batch_overall_by_ver, batch_methods_by_ver, batch_blocks_by_ver, batch_rows = await asyncio.to_thread(
            _decode_fact_batch, native_module, block_records, stratum_size_by_pair
        )
        fact_rows_audited += batch_rows
        for ver_id, block_count in batch_blocks_by_ver.items():
            decoded_blocks_by_version[ver_id] = decoded_blocks_by_version.get(ver_id, 0) + block_count
        for ver_id, sample in batch_overall_by_ver.items():
            overall_by_version.setdefault(ver_id, QualityAccumulator()).add_scaled(sample, 1.0)
        for ver_id, method_map in batch_methods_by_ver.items():
            ver_map = methods_by_version.setdefault(ver_id, {})
            for method_name, method_sample in method_map.items():
                ver_map.setdefault(method_name, QualityAccumulator()).add_scaled(method_sample, 1.0)
    return overall_by_version, methods_by_version, decoded_blocks_by_version, fact_rows_audited


def _has_merged_audited_version(
    version: VersionAuditProfile,
    decoded_block_count: int,
    sample_overall: QualityAccumulator | None,
    sample_methods_by_name: Mapping[str, QualityAccumulator],
    rollup: _QualityRollup,
) -> bool:
    format_bucket = rollup.buckets_by_format.setdefault(version.source_format, QualityAccumulator())
    state_bucket = (
        rollup.buckets_by_state.setdefault(version.primary_state, QualityAccumulator())
        if version.primary_state is not None
        else None
    )
    for bucket in (rollup.national, format_bucket):
        bucket.hospitals += 1
        bucket.total_negotiated_rates += version.payer_charge_count
    if state_bucket is not None:
        state_bucket.hospitals += 1
        state_bucket.total_negotiated_rates += version.payer_charge_count
    if (
        decoded_block_count <= 0
        or sample_overall is None
        or sample_overall.weighted_rows <= 0
        or version.payer_charge_count <= 0
    ):
        return False
    weight = version.payer_charge_count / sample_overall.weighted_rows
    rollup.national.add_scaled(sample_overall, weight)
    format_bucket.add_scaled(sample_overall, weight)
    if state_bucket is not None:
        state_bucket.add_scaled(sample_overall, weight)
    for method_name, method_sample in sample_methods_by_name.items():
        rollup.buckets_by_methodology.setdefault(method_name, QualityAccumulator()).add_scaled(method_sample, weight)
    return True


def _serialize_methodologies(
    buckets_by_methodology: Mapping[str, QualityAccumulator],
    total_weighted_rows: float,
) -> list[dict[str, Any]]:
    ordered_names = sorted(
        buckets_by_methodology,
        key=lambda name: (-buckets_by_methodology[name].weighted_rows, name),
    )
    methodology_entries: list[dict[str, Any]] = []
    for method_name in ordered_names:
        bucket = buckets_by_methodology[method_name]
        if bucket.weighted_rows <= 0:
            continue
        methodology_entries.append(
            {
                "methodology": method_name,
                "estimated_rate_count": int(round(bucket.weighted_rows)),
                "share": _share(bucket.weighted_rows, total_weighted_rows) or 0.0,
                "has_dollar_share": _share(bucket.actionable_dollar, bucket.weighted_rows) or 0.0,
                "has_percentage_share": _share(bucket.has_percentage, bucket.weighted_rows) or 0.0,
                "has_algorithm_share": _share(bucket.has_algorithm, bucket.weighted_rows) or 0.0,
                "has_estimated_amount_share": _share(bucket.estimated_amount, bucket.weighted_rows) or 0.0,
                "plan_missing_share": _share(bucket.plan_missing, bucket.weighted_rows) or 0.0,
            }
        )
    return methodology_entries


def _serialize_formats(buckets_by_format: Mapping[str, QualityAccumulator]) -> list[dict[str, Any]]:
    ordered_formats = sorted(
        buckets_by_format,
        key=lambda fmt: (-buckets_by_format[fmt].total_negotiated_rates, fmt),
    )
    return [
        {
            "source_format": fmt,
            "hospitals": buckets_by_format[fmt].hospitals,
            "total_negotiated_rates": buckets_by_format[fmt].total_negotiated_rates,
            "actionable_dollar_share": _share(
                buckets_by_format[fmt].actionable_dollar, buckets_by_format[fmt].weighted_rows
            ),
            "plan_missing_share": _share(buckets_by_format[fmt].plan_missing, buckets_by_format[fmt].weighted_rows),
            "cms_v3_percentile_share": _share(
                buckets_by_format[fmt].cms_v3_percentile, buckets_by_format[fmt].weighted_rows
            ),
        }
        for fmt in ordered_formats
    ]


def _serialize_states(buckets_by_state: Mapping[str, QualityAccumulator]) -> list[dict[str, Any]]:
    state_entries: list[dict[str, Any]] = []
    for state_code in sorted(buckets_by_state):
        bucket = buckets_by_state[state_code]
        state_entries.append(
            {
                "state": state_code,
                "hospitals": bucket.hospitals,
                "total_negotiated_rates": bucket.total_negotiated_rates,
                "actionable_dollar_share": _share(bucket.actionable_dollar, bucket.weighted_rows),
                "percentage_only_share": _share(bucket.percentage_only, bucket.weighted_rows),
                "algorithm_only_share": _share(bucket.algorithm_only, bucket.weighted_rows),
                "plan_missing_share": _share(bucket.plan_missing, bucket.weighted_rows),
                "estimated_amount_share": _share(bucket.estimated_amount, bucket.weighted_rows),
                "cms_v3_percentile_share": _share(bucket.cms_v3_percentile, bucket.weighted_rows),
                "quality_score": compute_state_quality_score(bucket),
            }
        )
    return state_entries


def _assemble_rate_quality_document(
    source_epoch: str,
    computed_at: str,
    sampling: _AuditSamplingStats,
    rollup: _QualityRollup,
    *,
    canonical_hospitals: int,
) -> dict[str, Any]:
    national = rollup.national
    return {
        "schema_version": 1,
        "materialized": True,
        "source_epoch": source_epoch,
        "computed_at": computed_at,
        "sampling": {
            "mode": sampling.mode,
            "versions_audited": sampling.versions_audited,
            "versions_total": sampling.versions_total,
            "fact_rows_audited": sampling.fact_rows_audited,
            "total_negotiated_rates": national.total_negotiated_rates,
            "max_blocks_per_version": sampling.max_blocks_per_version,
        },
        "summary": {
            "hospitals_published": national.hospitals,
            "canonical_hospitals": canonical_hospitals,
            "total_negotiated_rates": national.total_negotiated_rates,
            "actionable_dollar_share": _share(national.actionable_dollar, national.weighted_rows),
            "percentage_only_share": _share(national.percentage_only, national.weighted_rows),
            "algorithm_only_share": _share(national.algorithm_only, national.weighted_rows),
            "other_or_unpriced_share": _share(national.other_or_unpriced, national.weighted_rows),
            "plan_missing_share": _share(national.plan_missing, national.weighted_rows),
            "estimated_amount_share": _share(national.estimated_amount, national.weighted_rows),
            "non_dollar_with_estimate_share": _share(national.non_dollar_with_estimate, national.non_dollar),
            "cms_v3_median_share": _share(national.cms_v3_median, national.weighted_rows),
            "cms_v3_percentile_share": _share(national.cms_v3_percentile, national.weighted_rows),
            "cms_v3_allowed_count_share": _share(national.cms_v3_allowed_count, national.weighted_rows),
        },
        "methodologies": _serialize_methodologies(rollup.buckets_by_methodology, national.weighted_rows),
        "by_format": _serialize_formats(rollup.buckets_by_format),
        "states": _serialize_states(rollup.buckets_by_state),
    }


def _plan_fact_block_reads(
    version_profiles: Sequence[VersionAuditProfile],
    max_blocks_per_version: int,
) -> tuple[list[tuple[str, int]], dict[tuple[str, int], int]]:
    planned_pairs: list[tuple[str, int]] = []
    stratum_size_by_pair: dict[tuple[str, int], int] = {}
    for version in version_profiles:
        if version.payer_charge_count > 0 and (not version.has_packed_root or version.fact_block_count <= 0):
            raise HospitalPricingSourceUnavailableError(
                f"Published version {version.version_id} is missing packed root fact blocks"
            )
        if version.payer_charge_count <= 0 or version.fact_block_count <= 0:
            continue
        samples = stratified_fact_block_samples(version.version_id, version.fact_block_count, max_blocks_per_version)
        for ordinal, stratum_size in samples:
            pair = (version.version_id, ordinal)
            planned_pairs.append(pair)
            stratum_size_by_pair[pair] = stratum_size
    return planned_pairs, stratum_size_by_pair


async def compute_rate_quality_report(
    session: Any,
    db_schema: str,
    profiles: Sequence[HospitalGeoProfile],
    *,
    native_module: Any,
    source_epoch: str,
    computed_at: str,
    max_blocks_per_version: int = DEFAULT_MAX_FACT_BLOCKS_PER_VERSION,
) -> dict[str, Any]:
    """Audit block_kind=2 fact blocks across all published versions with hash-stratified weighting."""
    version_profiles = deduplicate_version_profiles(profiles)
    planned_pairs, stratum_size_by_pair = _plan_fact_block_reads(version_profiles, max_blocks_per_version)
    (
        overall_by_version,
        methods_by_version,
        decoded_blocks_by_version,
        fact_rows_audited,
    ) = await _collect_stratified_fact_samples(session, db_schema, planned_pairs, stratum_size_by_pair, native_module)
    rollup = _QualityRollup(
        national=QualityAccumulator(),
        buckets_by_format={},
        buckets_by_state={},
        buckets_by_methodology={},
    )
    versions_audited = sum(
        1
        for version in version_profiles
        if _has_merged_audited_version(
            version,
            decoded_blocks_by_version.get(version.version_id, 0),
            overall_by_version.get(version.version_id),
            methods_by_version.get(version.version_id, {}),
            rollup,
        )
    )
    if rollup.national.total_negotiated_rates > 0 and (fact_rows_audited <= 0 or versions_audited <= 0):
        raise HospitalPricingSourceUnavailableError(
            "Hospital rate quality audit decoded zero fact rows despite published negotiated rates"
        )
    is_full_census = fact_rows_audited > 0 and all(
        decoded_blocks_by_version.get(ver.version_id, 0) >= ver.fact_block_count
        for ver in version_profiles
        if ver.payer_charge_count > 0
    )
    sampling = _AuditSamplingStats(
        mode="full_census" if is_full_census else "stratified_population_weighted",
        versions_audited=versions_audited,
        versions_total=len(version_profiles),
        fact_rows_audited=fact_rows_audited,
        max_blocks_per_version=max_blocks_per_version,
    )
    return _assemble_rate_quality_document(
        source_epoch,
        computed_at,
        sampling,
        rollup,
        canonical_hospitals=len({profile.hospital_id for profile in profiles}),
    )
