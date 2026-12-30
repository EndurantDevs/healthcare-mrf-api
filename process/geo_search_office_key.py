# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Build sparse precomputed office_key mappings for geo-search projections via Rust planning."""

from __future__ import annotations

import asyncio
import importlib
import logging
import tempfile
import time
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from functools import lru_cache
from typing import Any
from uuid import UUID

import asyncpg

from process.registry.factory import lazy_module_proxy

_site_collapse_native = lazy_module_proxy("api.npi_address_site_collapse_native")
logger = logging.getLogger(__name__)
_EXPECTED_COPY_PLANNER_VERSION = "office_copy_planner.v1"
_OFFICE_COPY_SPOOL_BYTES = 32 * 1024 * 1024
_FALLBACK_DRAIN_THRESHOLD = 1024

OFFICE_KEY_COLUMN = "office_key"
SHARES_OFFICE_COLUMN = "shares_office"
OFFICE_LOCATION_KEYS_COLUMN = "office_location_keys"
OFFICE_KEY_MIN_SCORE = 45
OFFICE_MAP_COLUMNS = ("npi", "address_key", "office_key", "office_location_keys")
_PLAN_SITE_CHUNK_SIZE = 25_000
_CANDIDATE_FETCH_LIMIT = 50_000
_TYPE_ORDER = {"primary": 0, "practice": 1, "site": 2, "secondary": 3}


def _member_sort_key(row: Mapping[str, Any]) -> tuple[int, int, str]:
    """Order duplicate physical rows of one (npi, address_key) deterministically."""
    score = row.get("address_score")
    score_val = int(round(float(score))) if score is not None else -1
    type_rank = _TYPE_ORDER.get(str(row.get("type") or "").strip().lower(), 9)
    return (-score_val, type_rank, str(row.get("location_key") or ""))


@dataclass(frozen=True, slots=True)
class OfficeKeyPlanResult:
    """Sparse mapping rows and telemetry emitted by one office_key planning pass."""

    records: list[tuple[int, UUID, UUID, list[str]]]
    candidate_site_count: int
    merged_cluster_count: int
    mapped_identity_count: int


class _NormalizedRow(dict):
    """Internal marker distinguishing rows already normalized by _normalize_row_for_collapse."""


def _normalize_row_for_collapse(
    raw: Mapping[str, Any],
    *,
    canonical_ak: str | None = None,
    canonical_pk: str | None = None,
) -> dict[str, Any]:
    """Normalize one staged geo row into the dictionary shape expected by the collapse planner."""
    raw_get = raw.get
    if canonical_ak is not None:
        address_key = canonical_ak
    else:
        raw_ak = raw_get("address_key")
        address_key = _site_collapse_native.fast_canonical_uuid(raw_ak) or str(raw_ak or "")
    if canonical_pk is not None:
        premise_key = canonical_pk
    else:
        raw_pk = raw_get("premise_key")
        premise_key = _site_collapse_native.fast_canonical_uuid(raw_pk) or str(raw_pk or "")
    calibrated_score = raw_get("address_score")
    if calibrated_score is None:
        calibrated_score = raw_get("confidence_score")
    formatted_text = raw_get("formatted_address")
    if not formatted_text and (fmt_len := raw_get("formatted_address_len")):
        formatted_text = "x" * max(0, int(fmt_len))
    row_by_field: dict[str, Any] = {
        "npi": int(raw["npi"]),
        "address_key": address_key,
        "premise_key": premise_key,
        "address_site_key": premise_key,
        "location_key": str(raw_get("location_key") or ""),
        "entity_type": raw_get("entity_type") or "npi",
        "type": str(raw_get("type") or ""),
        "address_precision": raw_get("address_precision"),
        "first_line": raw_get("first_line") or "",
        "second_line": raw_get("second_line") or "",
        "formatted_address": formatted_text or "",
        "address_score": calibrated_score,
        "confidence_score": calibrated_score,
        "source_count": int(raw_get("source_count") or 0),
        "distinct_payer_count": int(raw_get("distinct_payer_count") or 0),
        "distinct_fhir_payer_count": int(raw_get("distinct_fhir_payer_count") or 0),
        "is_pmb": bool(raw_get("is_pmb") or False),
        "_is_inferred_npi": bool(raw_get("_is_inferred_npi") or raw_get("is_inferred_npi") or False),
        "location_status": "unknown",
    }
    raw_srids = raw_get("source_record_ids")
    ak_srid_count = raw_get("ak_srid_count")
    if raw_srids is not None:
        row_by_field["source_record_ids"] = list(raw_srids)
    elif ak_srid_count:
        row_by_field["source_record_ids"] = [""] * int(ak_srid_count)
    elif srid_count := raw_get("srid_count"):
        row_by_field["source_record_ids"] = [""] * int(srid_count)
    if ak_srid_count is not None:
        row_by_field["_ak_srid_count"] = int(ak_srid_count)
    return _NormalizedRow(row_by_field)


def _merge_exact_member_evidence(winner: dict[str, Any], members: Sequence[dict[str, Any]]) -> None:
    """Fold corroboration counters and longer formatted text across exact-key copies."""
    for counter_field in ("source_count", "distinct_payer_count", "distinct_fhir_payer_count"):
        winner[counter_field] = max(int(member.get(counter_field) or 0) for member in members)
    longest_formatted = max((str(member.get("formatted_address") or "") for member in members), key=len)
    if longest_formatted:
        winner["formatted_address"] = longest_formatted
    real_srids = list(
        dict.fromkeys(
            str(srid)
            for member in members
            for srid in (member.get("source_record_ids") or ())
            if isinstance(srid, str) and srid
        )
    )
    if real_srids:
        winner["source_record_ids"] = real_srids
    else:
        ak_counts = [int(member["_ak_srid_count"]) for member in members if member.get("_ak_srid_count") is not None]
        max_srid_len = max(
            ak_counts or [len(member.get("source_record_ids") or ()) for member in members],
            default=0,
        )
        if max_srid_len:
            winner["source_record_ids"] = [""] * max_srid_len


def _dedupe_exact_visible_rows(
    raw_rows: Sequence[Mapping[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, set[str]], dict[str, set[tuple[str, str]]]]:
    """Collapse duplicate physical rows sharing one (npi, address_key), keeping line variants."""
    from api.npi_address_site_collapse import DEDUPED_LINE_VARIANTS_FIELD, _site_collapse_identity

    rows_by_ak: dict[str, list[dict[str, Any]]] = defaultdict(list)
    location_keys_by_ak: dict[str, set[str]] = defaultdict(set)
    for raw in raw_rows:
        normalized = raw if isinstance(raw, _NormalizedRow) else _normalize_row_for_collapse(raw)
        if _site_collapse_identity(normalized, known_site_key=normalized["premise_key"]) is None:
            continue
        ak = normalized["address_key"]
        rows_by_ak[ak].append(normalized)
        location_key = normalized["location_key"]
        if location_key:
            location_keys_by_ak[ak].add(location_key)

    representatives: list[dict[str, Any]] = []
    seen_lines_by_ak: dict[str, set[tuple[str, str]]] = {}
    for ak, members in rows_by_ak.items():
        members.sort(key=_member_sort_key)
        winner = members[0]
        base_pair = (str(winner.get("first_line") or ""), str(winner.get("second_line") or ""))
        seen_pairs: set[tuple[str, str]] = {base_pair}
        if len(members) > 1:
            _merge_exact_member_evidence(winner, members)
            extra_variants = [
                pair
                for member in members[1:]
                if (pair := (str(member.get("first_line") or ""), str(member.get("second_line") or ""))) != base_pair
            ]
            if extra_variants:
                unique_variants = tuple(dict.fromkeys(extra_variants))
                winner[DEDUPED_LINE_VARIANTS_FIELD] = unique_variants
                seen_pairs.update(unique_variants)
        seen_lines_by_ak[ak] = seen_pairs
        representatives.append(winner)
    representatives.sort(key=_member_sort_key)
    return representatives, location_keys_by_ak, seen_lines_by_ak


def _is_veto_ambiguity_row(row: Mapping[str, Any], premise_key: str) -> bool:
    """Allow servable non-city_zip, non-mail, non-PMB copies (including unknown precision) as veto evidence."""
    if str(row.get("type") or "").strip().lower() == "mail":
        return False
    if row.get("is_pmb"):
        return False
    if str(row.get("address_precision") or "").strip().lower() == "city_zip":
        return False
    return bool(row.get("address_key") and premise_key)


def _prepare_site_planner_input(
    site_key: tuple[int, str],
    visible_raw: Sequence[Mapping[str, Any]],
    ambiguity_raw: Sequence[Mapping[str, Any]],
) -> (
    tuple[
        list[tuple[int, dict[str, Any], str, str]],
        list[tuple[int, dict[str, Any], str, str]],
        dict[str, set[str]],
    ]
    | None
):
    """Build eligible and ambiguity planner inputs for one multi-row >=45 site."""
    visible_rows, location_keys_by_ak, seen_lines_by_ak = _dedupe_exact_visible_rows(visible_raw)
    if len(visible_rows) <= 1:
        return None
    premise_key = site_key[1]
    eligible_entries = [
        (idx, visible_row, visible_row["address_key"], premise_key) for idx, visible_row in enumerate(visible_rows)
    ]
    ambiguity_entries: list[tuple[int, dict[str, Any], str, str]] = []
    seen_ambiguity_keys: set[tuple[str, str, str]] = set()
    for raw_entry in ambiguity_raw:
        normalized = raw_entry if isinstance(raw_entry, _NormalizedRow) else _normalize_row_for_collapse(raw_entry)
        if not _is_veto_ambiguity_row(normalized, premise_key):
            continue
        ak = normalized["address_key"]
        line_pair = (str(normalized.get("first_line") or ""), str(normalized.get("second_line") or ""))
        if ak in seen_lines_by_ak and line_pair in seen_lines_by_ak[ak]:
            continue
        dedupe_key = (ak, line_pair[0], line_pair[1])
        if dedupe_key in seen_ambiguity_keys:
            continue
        seen_ambiguity_keys.add(dedupe_key)
        ambiguity_entries.append((len(ambiguity_entries), normalized, ak, premise_key))
    return eligible_entries, ambiguity_entries, location_keys_by_ak


def _append_planned_chunk_records(
    site_batch: Sequence[tuple[tuple[int, str], list[tuple[int, dict[str, Any], str, str]], dict[str, set[str]]]],
    planned_clusters: Sequence[Sequence[Sequence[int]]],
    records: list[tuple[int, UUID, UUID, list[str]]],
) -> int:
    merged_clusters = 0
    for (site_key, eligible, location_keys_by_ak), clusters in zip(site_batch, planned_clusters, strict=True):
        npi_val = int(site_key[0])
        entry_by_index = {idx: entry_row for idx, entry_row, _ak, _sk in eligible}
        for cluster in clusters:
            if len(cluster) <= 1:
                continue
            merged_clusters += 1
            winner_ak = UUID(entry_by_index[cluster[0]]["address_key"])
            member_aks = [entry_by_index[idx]["address_key"] for idx in cluster]
            cluster_location_keys = sorted({lk for ak in member_aks for lk in location_keys_by_ak.get(ak, ())})
            if not cluster_location_keys:
                continue
            for member_ak in member_aks:
                records.append((npi_val, UUID(member_ak), winner_ak, cluster_location_keys))
    return merged_clusters


def plan_geo_office_keys(
    visible_rows_by_site: Mapping[tuple[int, str], Sequence[Mapping[str, Any]]],
    ambiguity_rows_by_site: Mapping[tuple[int, str], Sequence[Mapping[str, Any]]] | None = None,
) -> OfficeKeyPlanResult:
    """Plan sparse (npi, address_key) -> (office_key, office_location_keys) mappings for >=45 sites."""
    ambiguity_lookup = ambiguity_rows_by_site or {}
    prepared_sites: list[tuple[tuple[int, str], list[tuple[int, dict[str, Any], str, str]], dict[str, set[str]]]] = []
    ambiguity_by_site_key: dict[str, list[tuple[int, dict[str, Any], str, str]]] = {}

    for site_key, visible_raw in visible_rows_by_site.items():
        prepared = _prepare_site_planner_input(site_key, visible_raw, ambiguity_lookup.get(site_key, ()))
        if prepared is None:
            continue
        eligible_entries, ambiguity_entries, location_keys_by_ak = prepared
        prepared_sites.append((site_key, eligible_entries, location_keys_by_ak))
        if ambiguity_entries:
            ambiguity_by_site_key[f"{site_key[0]}:{site_key[1]}"] = ambiguity_entries

    if not prepared_sites:
        return OfficeKeyPlanResult(records=[], candidate_site_count=0, merged_cluster_count=0, mapped_identity_count=0)

    from api.npi_address_site_collapse import _plan_site_group_python
    from api.npi_address_site_collapse_native import plan_multi_site_groups

    mapped_records: list[tuple[int, UUID, UUID, list[str]]] = []
    merged_cluster_count = 0
    for chunk_start in range(0, len(prepared_sites), _PLAN_SITE_CHUNK_SIZE):
        site_batch = prepared_sites[chunk_start : chunk_start + _PLAN_SITE_CHUNK_SIZE]
        batch_entries = [(f"{site_key[0]}:{site_key[1]}", eligible) for site_key, eligible, _ in site_batch]
        planned_clusters = plan_multi_site_groups(
            batch_entries,
            ambiguity_by_site_key,
            allow_specificity_fold=True,
            python_site_planner=_plan_site_group_python,
        )
        merged_cluster_count += _append_planned_chunk_records(site_batch, planned_clusters, mapped_records)

    return OfficeKeyPlanResult(
        records=mapped_records,
        candidate_site_count=len(prepared_sites),
        merged_cluster_count=merged_cluster_count,
        mapped_identity_count=len(mapped_records),
    )


def _conflicting_premise_identities(
    candidate_rows: Sequence[Mapping[str, Any]],
    parsed_keys: Sequence[tuple[int | None, str, str]],
) -> set[tuple[int, str]]:
    """Detect (npi, address_key) pairs with >1 distinct premise_key or an unresolved NULL premise_key."""
    premises_by_identity: dict[tuple[int, str], set[str]] = defaultdict(set)
    conflicting_identities: set[tuple[int, str]] = set()
    for candidate_row, (npi_int, ak, premise_key) in zip(candidate_rows, parsed_keys, strict=True):
        if npi_int is None or not ak:
            continue
        identity = (npi_int, ak)
        if not premise_key or candidate_row.get("has_conflicting_premise"):
            conflicting_identities.add(identity)
            continue
        premises = premises_by_identity[identity]
        premises.add(premise_key)
        if len(premises) > 1:
            conflicting_identities.add(identity)
    return conflicting_identities


def group_rows_by_site(
    candidate_rows: Iterable[Mapping[str, Any]],
    *,
    min_score: int = OFFICE_KEY_MIN_SCORE,
) -> tuple[dict[tuple[int, str], list[Mapping[str, Any]]], dict[tuple[int, str], list[Mapping[str, Any]]]]:
    """Split raw staged site rows into >=min_score visible rows and ambiguity rows per (npi, premise_key)."""
    from api.npi_address_site_collapse_native import fast_canonical_uuid

    materialized_rows = candidate_rows if isinstance(candidate_rows, Sequence) else list(candidate_rows)
    parsed_keys: list[tuple[int | None, str, str]] = []
    for candidate_row in materialized_rows:
        row_get = candidate_row.get
        npi_raw = row_get("npi")
        parsed_keys.append(
            (
                None if npi_raw is None else int(npi_raw),
                fast_canonical_uuid(row_get("address_key")),
                fast_canonical_uuid(row_get("premise_key")),
            )
        )
    conflicting_identities = _conflicting_premise_identities(materialized_rows, parsed_keys)
    visible_by_site: dict[tuple[int, str], list[Mapping[str, Any]]] = defaultdict(list)
    ambiguity_by_site: dict[tuple[int, str], list[Mapping[str, Any]]] = defaultdict(list)
    for candidate_row, (npi_int, ak, premise_key) in zip(materialized_rows, parsed_keys, strict=True):
        if npi_int is None or not premise_key:
            continue
        row_get = candidate_row.get
        site_key = (npi_int, premise_key)
        eligibility_score = row_get("effective_score")
        if eligibility_score is None:
            eligibility_score = row_get("address_score")
        if eligibility_score is None:
            eligibility_score = row_get("confidence_score")
        is_facility = str(row_get("entity_type") or "").strip().lower() == "facility_anchor"
        is_inferred = bool(row_get("_is_inferred_npi") or row_get("is_inferred_npi"))
        is_conflicting = bool(ak and (npi_int, ak) in conflicting_identities)
        is_visible = (
            not is_facility
            and not is_inferred
            and not is_conflicting
            and bool(row_get("is_visible_eligible", True))
            and eligibility_score is not None
            and int(eligibility_score) >= min_score
        )
        raw_ak = row_get("address_key")
        normalized = _normalize_row_for_collapse(
            candidate_row,
            canonical_ak=ak or str(raw_ak or ""),
            canonical_pk=premise_key,
        )
        if is_visible:
            visible_by_site[site_key].append(normalized)
        else:
            ambiguity_by_site[site_key].append(normalized)
    return visible_by_site, ambiguity_by_site


async def write_office_map_records(
    connection: Any,
    schema_name: str,
    table_name: str,
    records: Sequence[tuple[int, UUID, UUID, list[str]]],
) -> int:
    """Bulk-load sparse office_key rows via binary COPY (with unnest fallback for lightweight mocks)."""
    if not records:
        return 0
    if hasattr(connection, "copy_records_to_table"):
        await connection.copy_records_to_table(
            table_name,
            schema_name=schema_name,
            records=records,
            columns=OFFICE_MAP_COLUMNS,
        )
        return len(records)
    from db.plan_release_storage import storage_relation

    relation = storage_relation(schema_name, table_name)
    await connection.execute(
        f"""INSERT INTO {relation} (npi, address_key, office_key, office_location_keys)
        SELECT * FROM unnest($1::bigint[], $2::uuid[], $3::uuid[], $4::text[][])""",
        [rec[0] for rec in records],
        [rec[1] for rec in records],
        [rec[2] for rec in records],
        [rec[3] for rec in records],
    )
    return len(records)


def create_office_map_table_sql(relation_sql: str) -> str:
    """Return DDL for the unlogged sparse office_key staging table."""
    return (
        f"CREATE UNLOGGED TABLE {relation_sql} ("
        "npi bigint NOT NULL, "
        "address_key uuid NOT NULL, "
        "office_key uuid NOT NULL, "
        "office_location_keys text[]"
        ") WITH (autovacuum_enabled = false)"
    )


def log_office_key_build_summary(
    projection_name: str,
    result: OfficeKeyPlanResult,
    *,
    started_monotonic: float,
    inactive_count: int | None = None,
) -> None:
    """Log deterministic build-time telemetry for office_key planning and optional inactive-row checks."""
    elapsed_ms = (time.monotonic() - started_monotonic) * 1000.0
    inactive_label = str(inactive_count) if inactive_count is not None else "unmeasured"
    logger.info(
        "%s office_key planning complete: candidate_sites=%d merged_clusters=%d "
        "mapped_identities=%d inactive_rows=%s elapsed_ms=%.1f",
        projection_name,
        result.candidate_site_count,
        result.merged_cluster_count,
        result.mapped_identity_count,
        inactive_label,
        elapsed_ms,
    )


def _trim_incomplete_trailing_site(
    rows: Sequence[Mapping[str, Any]],
) -> tuple[list[Mapping[str, Any]], tuple[int, UUID] | None, tuple[int, UUID] | None]:
    """Keep only complete (npi, premise_key) groups; return oversized single-site key if needed."""
    if not rows:
        return [], None, None
    first_key = (int(rows[0]["npi"]), UUID(str(rows[0]["premise_key"])))
    last_key = (int(rows[-1]["npi"]), UUID(str(rows[-1]["premise_key"])))
    if len(rows) < _CANDIDATE_FETCH_LIMIT:
        return list(rows), last_key, None
    if first_key == last_key:
        return [], None, first_key
    cut = len(rows) - 1
    while cut > 0 and (int(rows[cut]["npi"]), UUID(str(rows[cut]["premise_key"]))) == last_key:
        cut -= 1
    complete_rows = list(rows[: cut + 1])
    next_cursor = (int(complete_rows[-1]["npi"]), UUID(str(complete_rows[-1]["premise_key"])))
    return complete_rows, next_cursor, None


async def _fetch_candidate_window(
    connection: Any,
    candidates_relation: str,
    cursor_npi: int | None,
    cursor_premise: UUID | None,
    *,
    select_expr: str = "*",
) -> Sequence[Mapping[str, Any]]:
    if cursor_npi is None:
        return await connection.fetch(
            f"SELECT {select_expr} FROM {candidates_relation} AS c "
            f"ORDER BY c.npi, c.premise_key, c.address_key, c.location_key LIMIT {_CANDIDATE_FETCH_LIMIT}"
        )
    return await connection.fetch(
        f"SELECT {select_expr} FROM {candidates_relation} AS c "
        "WHERE (c.npi, c.premise_key) > ($1::bigint, $2::uuid) "
        f"ORDER BY c.npi, c.premise_key, c.address_key, c.location_key LIMIT {_CANDIDATE_FETCH_LIMIT}",
        cursor_npi,
        cursor_premise,
    )


@lru_cache(maxsize=1)
def _resolve_native_office_copy_planner() -> Any | None:
    try:
        native_module = importlib.import_module("ptg2_address_canon")
    except ImportError:
        return None
    version_fn = getattr(native_module, "office_copy_planner_version", None)
    planner_cls = getattr(native_module, "OfficeKeyCopyPlanner", None)
    if callable(version_fn) and planner_cls is not None and version_fn() == _EXPECTED_COPY_PLANNER_VERSION:
        return planner_cls
    return None


class _BinaryCopySpool:
    """Bounded in-memory/disk spool tracking exact written byte count for binary COPY IN."""

    def __init__(self, max_memory_bytes: int):
        self._spool = tempfile.SpooledTemporaryFile(max_size=max_memory_bytes)
        self.written_bytes = 0

    def __enter__(self) -> _BinaryCopySpool:
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self._spool.close()

    def write(self, payload: bytes) -> None:
        """Append binary COPY bytes to the spool and track total byte length."""
        if payload:
            self._spool.write(payload)
            self.written_bytes += len(payload)

    async def copy_to_office_map(
        self,
        connection: Any,
        *,
        schema_name: str,
        office_map_table_name: str,
        mapped_count: int,
    ) -> None:
        """Stream spooled binary COPY payload into office_map with shielded cancellation and byte accounting."""
        from process.uhc_flex_practitioner_async_safety import drain_operation

        self._spool.seek(0)
        copy_status = await drain_operation(
            connection.copy_to_table(
                office_map_table_name,
                schema_name=schema_name,
                source=self._spool,
                columns=OFFICE_MAP_COLUMNS,
                format="binary",
            ),
            preserve_cancellation=True,
        )
        if copy_status != f"COPY {mapped_count}" or self._spool.tell() != self.written_bytes:
            raise RuntimeError(
                f"office_map binary COPY accounting mismatch: expected COPY {mapped_count} ({self.written_bytes}B), "
                f"got {copy_status} ({self._spool.tell()}B)"
            )


async def _stream_plan_binary_copy(
    connection: Any,
    *,
    schema_name: str,
    office_map_table_name: str,
    binary_copy_query: str,
    projection_name: str,
    started: float,
) -> OfficeKeyPlanResult | None:
    """Stream an ordered candidate query via binary COPY into Rust OfficeKeyCopyPlanner and COPY IN."""
    if not (hasattr(connection, "copy_from_query") and hasattr(connection, "copy_to_table")):
        return None
    from api.npi_address_site_collapse import _plan_site_group_python
    from api.npi_address_site_collapse_native import _configured_backend_mode

    backend_mode = _configured_backend_mode()
    planner_cls = _resolve_native_office_copy_planner()
    if planner_cls is None:
        return None
    from process.network_fhir_typed_office_lookup import copy_from_query_to_consumer
    from process.uhc_flex_practitioner_async_safety import drain_operation

    planner = planner_cls(backend_mode, OFFICE_KEY_MIN_SCORE)
    with _BinaryCopySpool(_OFFICE_COPY_SPOOL_BYTES) as spool:

        def _consume_chunk(payload: bytes) -> None:
            planner.feed_copy_bytes(payload)
            if planner.pending_fallback_count() >= _FALLBACK_DRAIN_THRESHOLD:
                spool.write(planner.drain_fallback(_plan_site_group_python))
            spool.write(planner.take_output_bytes())

        await copy_from_query_to_consumer(connection, binary_copy_query, consume=_consume_chunk)
        tail_bytes, _input_rows, site_count, cluster_count, mapped_count = await drain_operation(
            asyncio.to_thread(planner.finish, _plan_site_group_python),
            preserve_cancellation=True,
        )
        spool.write(tail_bytes)
        if mapped_count > 0:
            await spool.copy_to_office_map(
                connection,
                schema_name=schema_name,
                office_map_table_name=office_map_table_name,
                mapped_count=int(mapped_count),
            )
    summary = OfficeKeyPlanResult(
        records=[],
        candidate_site_count=int(site_count),
        merged_cluster_count=int(cluster_count),
        mapped_identity_count=int(mapped_count),
    )
    log_office_key_build_summary(projection_name, summary, started_monotonic=started)
    return summary


def _split_trailing_npi(
    combined_rows: list[Mapping[str, Any]],
    *,
    is_final_batch: bool,
) -> tuple[list[Mapping[str, Any]], list[Mapping[str, Any]]]:
    if is_final_batch or not combined_rows:
        return combined_rows, []
    last_npi = int(combined_rows[-1]["npi"])
    cut = len(combined_rows) - 1
    while cut >= 0 and int(combined_rows[cut]["npi"]) == last_npi:
        cut -= 1
    return combined_rows[: cut + 1], combined_rows[cut + 1 :]


async def _plan_and_write_chunk(
    connection: Any,
    schema_name: str,
    office_map_table_name: str,
    chunk_rows: Sequence[Mapping[str, Any]],
) -> tuple[int, int, int]:
    if not chunk_rows:
        return 0, 0, 0
    if "npi" not in chunk_rows[0]:
        raise ValueError("office_key candidate row missing required column 'npi'")
    vis_by_site, amb_by_site = group_rows_by_site(chunk_rows)
    planned = plan_geo_office_keys(vis_by_site, amb_by_site)
    if planned.records:
        await write_office_map_records(connection, schema_name, office_map_table_name, planned.records)
    return planned.candidate_site_count, planned.merged_cluster_count, planned.mapped_identity_count


async def _stream_cursor_ordered_fallback(
    connection: Any,
    *,
    schema_name: str,
    office_map_table_name: str,
    ordered_query: str,
) -> tuple[int, int, int]:
    total_sites, total_clusters, total_mapped = 0, 0, 0
    carry_rows: list[Mapping[str, Any]] = []
    cursor_name = "_office_key_cand_cur"
    async with connection.transaction():
        await connection.execute(f"DECLARE {cursor_name} NO SCROLL CURSOR FOR {ordered_query}")
        while True:
            batch_rows = await connection.fetch(f"FETCH {_CANDIDATE_FETCH_LIMIT} FROM {cursor_name}")
            if not batch_rows:
                break
            complete_rows, carry_rows = _split_trailing_npi(
                [*carry_rows, *batch_rows], is_final_batch=(len(batch_rows) < _CANDIDATE_FETCH_LIMIT)
            )
            sites, clusters, mapped = await _plan_and_write_chunk(
                connection, schema_name, office_map_table_name, complete_rows
            )
            total_sites += sites
            total_clusters += clusters
            total_mapped += mapped
        # Close cursor only on normal completion; savepoint rollback closes it on failure without masking SQL errors.
        await connection.execute(f"CLOSE {cursor_name}")
        sites, clusters, mapped = await _plan_and_write_chunk(
            connection, schema_name, office_map_table_name, carry_rows
        )
        total_sites += sites
        total_clusters += clusters
        total_mapped += mapped
    return total_sites, total_clusters, total_mapped


async def _stream_plan_ordered_fallback(
    connection: Any,
    *,
    schema_name: str,
    office_map_table_name: str,
    ordered_query: str,
    projection_name: str,
    started: float,
) -> OfficeKeyPlanResult:
    """Fallback ordered query planner when native binary COPY planning is unavailable."""
    if isinstance(connection, asyncpg.Connection):
        total_sites, total_clusters, total_mapped = await _stream_cursor_ordered_fallback(
            connection,
            schema_name=schema_name,
            office_map_table_name=office_map_table_name,
            ordered_query=ordered_query,
        )
    else:
        fetched_rows = await connection.fetch(ordered_query)
        total_sites, total_clusters, total_mapped = await _plan_and_write_chunk(
            connection, schema_name, office_map_table_name, fetched_rows
        )
    summary = OfficeKeyPlanResult(
        records=[],
        candidate_site_count=total_sites,
        merged_cluster_count=total_clusters,
        mapped_identity_count=total_mapped,
    )
    log_office_key_build_summary(projection_name, summary, started_monotonic=started)
    return summary


async def _stream_plan_keyset_candidates(
    connection: Any,
    *,
    schema_name: str,
    office_map_table_name: str,
    candidates_relation: str,
    projection_name: str,
    candidate_columns: Sequence[str] | None,
    started: float,
) -> OfficeKeyPlanResult:
    cursor_npi: int | None = None
    cursor_premise: UUID | None = None
    total_sites, total_clusters, total_mapped = 0, 0, 0
    select_expr = ", ".join(candidate_columns) if candidate_columns else "*"

    while True:
        fetched = await _fetch_candidate_window(
            connection, candidates_relation, cursor_npi, cursor_premise, select_expr=select_expr
        )
        if not fetched:
            break
        if "npi" not in fetched[0]:
            raise ValueError("office_key candidate row missing required column 'npi'")
        complete_rows, next_cursor, oversized_key = _trim_incomplete_trailing_site(fetched)
        if oversized_key is not None:
            complete_rows = list(
                await connection.fetch(
                    f"SELECT {select_expr} FROM {candidates_relation} AS c "
                    "WHERE c.npi = $1::bigint AND c.premise_key = $2::uuid ORDER BY c.address_key, c.location_key",
                    oversized_key[0],
                    oversized_key[1],
                )
            )
            next_cursor = oversized_key
        if complete_rows:
            vis_by_site, amb_by_site = group_rows_by_site(complete_rows)
            planned = plan_geo_office_keys(vis_by_site, amb_by_site)
            total_sites += planned.candidate_site_count
            total_clusters += planned.merged_cluster_count
            total_mapped += planned.mapped_identity_count
            if planned.records:
                await write_office_map_records(connection, schema_name, office_map_table_name, planned.records)
        if next_cursor is None or (len(fetched) < _CANDIDATE_FETCH_LIMIT and oversized_key is None):
            break
        cursor_npi, cursor_premise = next_cursor

    summary = OfficeKeyPlanResult(
        records=[],
        candidate_site_count=total_sites,
        merged_cluster_count=total_clusters,
        mapped_identity_count=total_mapped,
    )
    log_office_key_build_summary(projection_name, summary, started_monotonic=started)
    return summary


async def stream_plan_office_map_from_candidates(
    connection: Any,
    *,
    schema_name: str,
    office_map_table_name: str,
    candidates_relation: str,
    projection_name: str,
    candidate_columns: Sequence[str] | None = None,
    binary_copy_query: str | None = None,
    fallback_query: str | None = None,
) -> OfficeKeyPlanResult:
    """Stream complete (npi, premise_key) candidate chunks through Rust planning into binary COPY."""
    started = time.monotonic()
    if binary_copy_query is not None:
        native_summary = await _stream_plan_binary_copy(
            connection,
            schema_name=schema_name,
            office_map_table_name=office_map_table_name,
            binary_copy_query=binary_copy_query,
            projection_name=projection_name,
            started=started,
        )
        if native_summary is not None:
            return native_summary
        return await _stream_plan_ordered_fallback(
            connection,
            schema_name=schema_name,
            office_map_table_name=office_map_table_name,
            ordered_query=fallback_query or binary_copy_query,
            projection_name=projection_name,
            started=started,
        )
    return await _stream_plan_keyset_candidates(
        connection,
        schema_name=schema_name,
        office_map_table_name=office_map_table_name,
        candidates_relation=candidates_relation,
        projection_name=projection_name,
        candidate_columns=candidate_columns,
        started=started,
    )
