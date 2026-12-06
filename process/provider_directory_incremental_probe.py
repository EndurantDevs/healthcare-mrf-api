# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Pre-download unchanged detection and per-collection incremental planning."""

from __future__ import annotations

import datetime as dt
import json
import urllib.parse
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from db.plan_release_storage import storage_relation
from process.provider_directory_incremental_baseline import (
    INCREMENTAL_BASELINE_METADATA_KEY,
    MAX_DELTA_ROWS,
    MAX_UNCHANGED_OVERLAP_VERIFY_ROWS,
    acquisition_contract_sha256,
    configured_delta_overlap_seconds,
    configured_incremental_max_age_days,
    is_raw_fhir_id_resource,
    is_sha256_hex,
    is_strong_etag,
    normalize_utc_timestamp,
    stable_bulk_output_url_sha256,
    utc_now_iso,
)
from process.provider_directory_time_partition_primitives import (
    format_utc_instant,
    parse_utc_instant,
)


@dataclass(frozen=True)
class IncumbentEditionState:
    """Immutable snapshot of the currently serving published edition for an endpoint."""

    endpoint_id: str
    dataset_id: str
    dataset_hash: str
    schema_name: str
    is_named_edition: bool
    resource_hash_contract: str
    semantic_projection_as_of: str | None
    selected_resources: tuple[str, ...]
    resource_counts_by_type: dict[str, int]
    resource_hashes_by_type: dict[str, str]
    baseline_by_key: dict[str, Any]


@dataclass(frozen=True)
class CollectionIncrementalPlan:
    """Planned execution strategy for one FHIR resource family."""

    resource_type: str
    mode: str
    expected_bundle_total: int | None = None
    delta_since: str | None = None
    prior_baseline_by_field: dict[str, Any] = field(default_factory=dict)
    probe_summary_by_field: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class SourceGroupIncrementalPlan:
    """Resolved incremental plan across all selected collections of a source group."""

    incumbent: IncumbentEditionState
    checked_at: str
    plans_by_resource: dict[str, CollectionIncrementalPlan]
    is_all_unchanged: bool


def _json_dict(raw_payload: Any) -> dict[str, Any]:
    if isinstance(raw_payload, str):
        try:
            decoded_map = json.loads(raw_payload)
        except ValueError:
            return {}
        return decoded_map if isinstance(decoded_map, dict) else {}
    return dict(raw_payload) if isinstance(raw_payload, Mapping) else {}


def has_configured_last_updated_filter(start_url: str) -> bool:
    """Return whether a collection start URL already configures a _lastUpdated search predicate."""
    parsed_url = urllib.parse.urlsplit(start_url)
    return any(
        param_key == "_lastUpdated" for param_key, _ in urllib.parse.parse_qsl(parsed_url.query, keep_blank_values=True)
    )


def build_count_probe_url(
    start_url: str,
    *,
    gt_last_updated: str | None = None,
    ge_last_updated: str | None = None,
) -> str:
    """Construct a deterministic _summary=count FHIR R4 search URL preserving configured bounds."""
    parsed_url = urllib.parse.urlsplit(start_url)
    filtered_pairs = [
        (param_key, param_val)
        for param_key, param_val in urllib.parse.parse_qsl(parsed_url.query, keep_blank_values=True)
        if param_key not in {"_count", "_summary", "_offset", "page", "pageSize"}
    ]
    if gt_last_updated is not None:
        filtered_pairs.append(("_lastUpdated", f"gt{gt_last_updated}"))
    if ge_last_updated is not None:
        filtered_pairs.append(("_lastUpdated", f"ge{ge_last_updated}"))
    filtered_pairs.append(("_summary", "count"))
    encoded_query = urllib.parse.urlencode(filtered_pairs)
    return urllib.parse.urlunsplit((parsed_url.scheme, parsed_url.netloc, parsed_url.path, encoded_query, ""))


def build_delta_start_url(start_url: str, *, ge_last_updated: str) -> str:
    """Attach _lastUpdated=ge<instant> onto a collection's canonical start URL preserving configured bounds."""
    parsed_url = urllib.parse.urlsplit(start_url)
    preserved_pairs = list(urllib.parse.parse_qsl(parsed_url.query, keep_blank_values=True))
    preserved_pairs.append(("_lastUpdated", f"ge{ge_last_updated}"))
    encoded_query = urllib.parse.urlencode(preserved_pairs)
    return urllib.parse.urlunsplit((parsed_url.scheme, parsed_url.netloc, parsed_url.path, encoded_query, ""))


def _extract_proof_summary(metadata_by_key: Mapping[str, Any]) -> tuple[dict[str, int], dict[str, str]]:
    admission_by_key = metadata_by_key.get("provider_directory_content_proof_admission_summary_v1")
    proof_by_key = (
        admission_by_key
        if isinstance(admission_by_key, Mapping)
        else metadata_by_key.get("provider_directory_content_proof_v1")
    )
    if not isinstance(proof_by_key, Mapping):
        summary_by_key = metadata_by_key.get("source_summary_v1")
        raw_counts_map = summary_by_key.get("resource_counts") if isinstance(summary_by_key, Mapping) else None
        counts_by_type = (
            {
                str(res_key): int(count_val)
                for res_key, count_val in raw_counts_map.items()
                if type(count_val) is int and count_val >= 0
            }
            if isinstance(raw_counts_map, Mapping)
            else {}
        )
        return counts_by_type, {}
    raw_counts = proof_by_key.get("resource_counts")
    raw_hashes = proof_by_key.get("resource_hashes")
    counts_by_type = (
        {
            str(res_key): int(count_val)
            for res_key, count_val in raw_counts.items()
            if type(count_val) is int and count_val >= 0
        }
        if isinstance(raw_counts, Mapping)
        else {}
    )
    hashes_by_type = (
        {
            str(res_key): str(hash_val)
            for res_key, hash_val in raw_hashes.items()
            if isinstance(hash_val, str) and len(hash_val) == 64
        }
        if isinstance(raw_hashes, Mapping)
        else {}
    )
    return counts_by_type, hashes_by_type


def _incumbent_from_header(
    header_by_field: Mapping[str, Any],
    *,
    endpoint_id: str,
    schema_name: str,
    is_named_edition: bool,
) -> IncumbentEditionState | None:
    dataset_id = str(header_by_field.get("dataset_id") or "").strip()
    dataset_hash = str(header_by_field.get("dataset_hash") or "").strip()
    if not dataset_id or len(dataset_hash) != 64:
        return None
    full_meta_by_key = _json_dict(header_by_field.get("publication_metadata_json"))
    summary_meta_by_key = _json_dict(header_by_field.get("publication_metadata_summary_json"))
    merged_meta_by_key = {**full_meta_by_key, **summary_meta_by_key}
    baseline_by_key = _json_dict(merged_meta_by_key.get(INCREMENTAL_BASELINE_METADATA_KEY))
    if baseline_by_key.get("version") != 1 or not isinstance(baseline_by_key.get("resources"), Mapping):
        return None
    counts_by_type, hashes_by_type = _extract_proof_summary(merged_meta_by_key)
    raw_selected = merged_meta_by_key.get("selected_resources")
    if not isinstance(raw_selected, list) or not all(isinstance(rt, str) for rt in raw_selected):
        return None
    hash_contract = str(
        merged_meta_by_key.get("resource_hash_contract")
        or _json_dict(full_meta_by_key.get("provider_directory_content_proof_v1")).get("resource_hash_contract")
        or "transport_neutral_v2"
    )
    projection_as_of = merged_meta_by_key.get("semantic_projection_as_of")
    return IncumbentEditionState(
        endpoint_id=endpoint_id,
        dataset_id=dataset_id,
        dataset_hash=dataset_hash,
        schema_name=schema_name,
        is_named_edition=is_named_edition,
        resource_hash_contract=hash_contract,
        semantic_projection_as_of=projection_as_of if isinstance(projection_as_of, str) else None,
        selected_resources=tuple(sorted(set(raw_selected))),
        resource_counts_by_type=counts_by_type,
        resource_hashes_by_type=hashes_by_type,
        baseline_by_key=baseline_by_key,
    )


async def load_incumbent_edition_state(
    directory: Any,
    endpoint_id: str,
) -> IncumbentEditionState | None:
    """Load the currently serving published edition and its incremental baseline via directory.db."""
    from process.provider_directory_generic_source_policy import _FACTORY
    from process.provider_directory_named_edition import find_current_edition, read_edition_header
    from process.provider_directory_projection_stage import _copy_driver
    from process.provider_directory_source_storage_binding import NamedFHIRSourceStorage

    if directory.db._transaction_binding() is not None:
        return None
    factory = _FACTORY.get()
    binding = getattr(factory, "storage_binding", None)
    catalog_schema = binding.catalog_schema if binding is not None else directory._schema()
    if isinstance(binding, NamedFHIRSourceStorage):
        factory._require_current_policy()
    try:
        async with directory.db.transaction() as session:
            connection = await _copy_driver(session)
            pointer = await find_current_edition(connection, catalog_schema, endpoint_id)
            if pointer is not None:
                header = await read_edition_header(connection, pointer["schema_name"], pointer["dataset_id"])
                if header is None or header["endpoint_id"] != endpoint_id:
                    return None
                return _incumbent_from_header(
                    dict(header),
                    endpoint_id=endpoint_id,
                    schema_name=pointer["schema_name"],
                    is_named_edition=True,
                )
    except Exception:
        if isinstance(binding, NamedFHIRSourceStorage):
            return None
    if isinstance(binding, NamedFHIRSourceStorage):
        return None
    dataset_table = storage_relation(catalog_schema, "provider_directory_endpoint_dataset")
    try:
        legacy_row = await directory.db.first(
            f"SELECT dataset_id, dataset_hash, publication_metadata_json, publication_metadata_summary_json "
            f"FROM {dataset_table} "
            "WHERE endpoint_id = :endpoint_id AND is_current = true AND status = 'published' "
            "AND published_at IS NOT NULL AND superseded_at IS NULL LIMIT 1",
            endpoint_id=endpoint_id,
        )
    except Exception:
        return None
    mapped_by_key = directory._pagination_checkpoint_row_mapping(legacy_row)
    if not mapped_by_key:
        return None
    return _incumbent_from_header(
        mapped_by_key,
        endpoint_id=endpoint_id,
        schema_name=catalog_schema,
        is_named_edition=False,
    )


def _is_standard_incremental_source(directory: Any, source_by_field: Mapping[str, Any]) -> bool:
    if directory.network_first.is_source(directory, source_by_field):
        return False
    if directory.source_selection.search_directory_adapter(source_by_field) is not None:
        return False
    if directory._uses_alohr_graphql_connector(source_by_field):
        return False
    if directory._uses_uhc_official_file_connector(source_by_field):
        return False
    if directory.uhc_scan.is_source(directory, source_by_field):
        return False
    if directory.current_version_census_contract(source_by_field) is not None:
        return False
    if directory._is_aetna_medicaid_targeted_source(source_by_field):
        return False
    raw_partition_cfg = directory._source_metadata(source_by_field).get(directory.LAST_UPDATED_PARTITION_METADATA_KEY)
    if isinstance(raw_partition_cfg, Mapping) and raw_partition_cfg.get("enabled") is True:
        return False
    return True


def can_reuse_partial_collections(directory: Any, source_by_field: Mapping[str, Any], resources: list[str]) -> bool:
    """Return True when unchanged collections can be reused alongside re-fetched ones."""
    if any(directory._needs_practitioner_role_reverse_lookup(source_by_field, rt) for rt in resources):
        return False
    api_base = directory._canonical_base(source_by_field.get("canonical_api_base") or source_by_field.get("api_base"))
    carefirst_mod = getattr(directory.source_selection, "carefirst", None)
    priority_mod = getattr(directory.source_selection, "priority_health", None)
    if carefirst_mod is not None and hasattr(carefirst_mod, "is_source") and carefirst_mod.is_source(api_base):
        return False
    if priority_mod is not None and hasattr(priority_mod, "is_source") and priority_mod.is_source(api_base):
        return False
    return True


def _is_baseline_fresh_and_matching(
    incumbent: IncumbentEditionState,
    *,
    expected_contract_sha256: str,
    selected_resources: tuple[str, ...],
    resource_hash_contract: str,
) -> bool:
    if incumbent.selected_resources != selected_resources:
        return False
    if incumbent.resource_hash_contract != resource_hash_contract:
        return False
    baseline_by_key = incumbent.baseline_by_key
    if baseline_by_key.get("acquisition_contract_sha256") != expected_contract_sha256:
        return False
    full_scan_str = normalize_utc_timestamp(baseline_by_key.get("full_scan_completed_at"))
    if full_scan_str is None:
        return False
    full_scan_dt = parse_utc_instant(full_scan_str)
    age_seconds = (dt.datetime.now(dt.UTC) - full_scan_dt).total_seconds()
    return age_seconds <= configured_incremental_max_age_days() * 86_400


async def _fetch_bundle_count(
    directory: Any,
    source_by_field: dict[str, Any],
    probe_url: str,
    timeout: int,
) -> int | None:
    fetch_tuple, is_blocked = await directory._fetch_cooldown_checkpoint_page(
        source_by_field,
        probe_url,
        (None, None, "TimeoutError: incremental count probe timed out", 0),
        timeout=min(max(5, timeout), 30),
        deadline_at=None,
    )
    status_code, payload_by_key, fetch_error, _elapsed = fetch_tuple
    if is_blocked or status_code != 200 or fetch_error or not isinstance(payload_by_key, Mapping):
        return None
    if payload_by_key.get("resourceType") != "Bundle":
        return None
    raw_total = payload_by_key.get("total")
    if isinstance(raw_total, bool) or not isinstance(raw_total, int) or raw_total < 0:
        return None
    return raw_total


@dataclass(frozen=True)
class _OverlapVerifyContext:
    resource_type: str
    start_url: str
    overlap_since: str
    prev_max_lu: str
    timeout: int


async def _fetch_incumbent_hashes_by_id(
    directory: Any,
    incumbent: IncumbentEditionState,
    resource_type: str,
    candidate_ids: set[str],
) -> dict[str, str]:
    from process.provider_directory_compact_edition import compact_edition_tables
    from process.provider_directory_projection_stage import _copy_driver

    if not candidate_ids:
        return {}
    ordered_ids = sorted(candidate_ids)
    async with directory.db.transaction() as session:
        connection = await _copy_driver(session)
        compact_tables = (
            await compact_edition_tables(connection, incumbent.schema_name) if incumbent.is_named_edition else None
        )
        relation_sql = (
            compact_tables.relation("aliases")
            if compact_tables is not None
            else storage_relation(incumbent.schema_name, "provider_directory_dataset_resource")
        )
        raw_entries = await connection.fetch(
            f"SELECT resource_id, payload_hash FROM {relation_sql} "
            "WHERE dataset_id = $1 AND resource_type = $2 AND resource_id = ANY($3::varchar[])",
            incumbent.dataset_id,
            resource_type,
            ordered_ids,
        )
        return {str(entry["resource_id"]): str(entry["payload_hash"]) for entry in raw_entries}


def _count_overlap_at_max(fetched_entries: list[dict[str, Any]], max_dt: dt.datetime) -> int | None:
    lu_by_id: dict[str, dt.datetime] = {}
    for entry_by_key in fetched_entries:
        resource_id = str(entry_by_key.get("resource_id") or entry_by_key.get("id") or "").strip()
        fhir_meta = entry_by_key.get("fhir_meta")
        raw_lu = fhir_meta.get("lastUpdated") if isinstance(fhir_meta, Mapping) else None
        norm_lu = normalize_utc_timestamp(raw_lu)
        if not resource_id or norm_lu is None:
            return None
        parsed_dt = parse_utc_instant(norm_lu)
        if parsed_dt > max_dt:
            return None
        lu_by_id[resource_id] = parsed_dt
    return sum(1 for dt_val in lu_by_id.values() if dt_val == max_dt)


async def _fetch_overlap_candidate_records(
    directory: Any,
    source_by_field: dict[str, Any],
    incumbent: IncumbentEditionState,
    verify_ctx: _OverlapVerifyContext,
    expected_ge_total: int,
) -> tuple[list[dict[str, Any]], int] | None:
    endpoint_field = directory.RESOURCE_ENDPOINT_FIELDS.get(verify_ctx.resource_type)
    model = directory.RESOURCE_MODELS_BY_TYPE.get(verify_ctx.resource_type)
    if not endpoint_field or model is None:
        return None
    overlap_url = build_delta_start_url(verify_ctx.start_url, ge_last_updated=verify_ctx.overlap_since)
    probe_source_by_field: dict[str, Any] = {
        **source_by_field,
        endpoint_field: overlap_url,
        "_pagination_checkpoint_context": None,
        "_resource_hash_contract": incumbent.resource_hash_contract,
    }
    if incumbent.semantic_projection_as_of is not None:
        probe_source_by_field["_semantic_projection_as_of"] = incumbent.semantic_projection_as_of
    overlap_fetch = await directory._fetch_resource_rows(
        probe_source_by_field,
        verify_ctx.resource_type,
        per_resource_limit=MAX_UNCHANGED_OVERLAP_VERIFY_ROWS,
        page_limit=0,
        page_count=min(100, max(10, expected_ge_total)),
        timeout=min(max(5, verify_ctx.timeout), 30),
        run_id=None,
        row_batch_handler=None,
        retain_rows=True,
        bulk_export=False,
        pagination_checkpoint=None,
        deferred_materialization=True,
    )
    if (
        overlap_fetch is None
        or not overlap_fetch.complete
        or overlap_fetch.error
        or overlap_fetch.is_bounded
        or overlap_fetch.row_limit_reached
    ):
        return None
    at_max_count = _count_overlap_at_max(overlap_fetch.rows, parse_utc_instant(verify_ctx.prev_max_lu))
    if at_max_count is None or at_max_count < 1:
        return None
    retained_records = directory._endpoint_dataset_resource_rows(
        model,
        overlap_fetch.rows,
        dataset_id=incumbent.dataset_id,
        resource_hash_contract=incumbent.resource_hash_contract,
    )
    if len(retained_records) != expected_ge_total:
        return None
    return retained_records, at_max_count


async def _verify_overlap_window_unchanged(
    directory: Any,
    source_by_field: dict[str, Any],
    prior_by_field: Mapping[str, Any],
    incumbent: IncumbentEditionState,
    source_ids: tuple[str, ...],
    verify_ctx: _OverlapVerifyContext,
) -> int | None:
    if not is_raw_fhir_id_resource(verify_ctx.resource_type, incumbent.resource_hash_contract, source_ids):
        return None
    ge_probe_url = build_count_probe_url(verify_ctx.start_url, ge_last_updated=verify_ctx.overlap_since)
    ge_total = await _fetch_bundle_count(directory, source_by_field, ge_probe_url, verify_ctx.timeout)
    if ge_total is None or ge_total < 1 or ge_total > MAX_UNCHANGED_OVERLAP_VERIFY_ROWS:
        return None
    fetched_pair = await _fetch_overlap_candidate_records(directory, source_by_field, incumbent, verify_ctx, ge_total)
    if fetched_pair is None:
        return None
    candidate_records, at_max_count = fetched_pair
    prior_at_max = prior_by_field.get("at_max_last_updated_count")
    if type(prior_at_max) is int and prior_at_max > 0 and at_max_count != prior_at_max:
        return None
    candidate_ids = {str(rec_by_key["resource_id"]) for rec_by_key in candidate_records}
    try:
        incumbent_hashes_by_id = await _fetch_incumbent_hashes_by_id(
            directory, incumbent, verify_ctx.resource_type, candidate_ids
        )
    except Exception:
        return None
    if len(incumbent_hashes_by_id) != len(candidate_records):
        return None
    if any(
        incumbent_hashes_by_id.get(str(rec_by_key["resource_id"])) != str(rec_by_key["payload_hash"])
        for rec_by_key in candidate_records
    ):
        return None
    return len(candidate_records)


def _build_delta_or_full_rest_plan(
    resource_type: str,
    prior_by_field: Mapping[str, Any],
    *,
    incumbent: IncumbentEditionState,
    source_ids: tuple[str, ...],
    allow_partial_or_delta: bool,
    current_total: int,
    gt_total: int,
    prev_max_lu: str,
) -> CollectionIncrementalPlan:
    is_raw_id = is_raw_fhir_id_resource(resource_type, incumbent.resource_hash_contract, source_ids)
    prev_raw_count = prior_by_field.get("raw_count")
    prev_total = int(prior_by_field["bundle_total"])
    max_delta_cap = min(MAX_DELTA_ROWS, max(1, prev_total // 2))
    can_use_delta = bool(
        allow_partial_or_delta
        and is_raw_id
        and type(prev_raw_count) is int
        and prev_raw_count == prev_total
        and incumbent.resource_counts_by_type.get(resource_type) == prev_raw_count
        and 0 <= gt_total <= max_delta_cap
    )
    if can_use_delta:
        overlap_td = dt.timedelta(seconds=configured_delta_overlap_seconds())
        delta_since_str = format_utc_instant(parse_utc_instant(prev_max_lu) - overlap_td)
        return CollectionIncrementalPlan(
            resource_type=resource_type,
            mode="delta",
            expected_bundle_total=current_total,
            delta_since=delta_since_str,
            prior_baseline_by_field=dict(prior_by_field),
            probe_summary_by_field={"current_total": current_total, "gt_total": gt_total},
        )
    return CollectionIncrementalPlan(
        resource_type=resource_type,
        mode="full",
        expected_bundle_total=current_total,
        prior_baseline_by_field=dict(prior_by_field),
        probe_summary_by_field={"current_total": current_total, "gt_total": gt_total},
    )


async def _reuse_plan_if_overlap_unchanged(
    directory: Any,
    source_by_field: dict[str, Any],
    prior_by_field: Mapping[str, Any],
    incumbent: IncumbentEditionState,
    source_ids: tuple[str, ...],
    *,
    verify_ctx: _OverlapVerifyContext,
    current_total: int,
) -> CollectionIncrementalPlan | None:
    verified_overlap_count = await _verify_overlap_window_unchanged(
        directory, source_by_field, prior_by_field, incumbent, source_ids, verify_ctx
    )
    if verified_overlap_count is None:
        return None
    return CollectionIncrementalPlan(
        resource_type=verify_ctx.resource_type,
        mode="reuse",
        expected_bundle_total=current_total,
        prior_baseline_by_field=dict(prior_by_field),
        probe_summary_by_field={
            "current_total": current_total,
            "gt_total": 0,
            "overlap_verified_rows": verified_overlap_count,
        },
    )


def _validated_rest_probe_prior(
    directory: Any,
    source_by_field: dict[str, Any],
    resource_type: str,
    prior_by_field: Mapping[str, Any],
) -> tuple[str, int] | None:
    start_url = directory._resource_start_url(source_by_field, resource_type, page_count=100)
    prev_total = prior_by_field.get("bundle_total")
    if (
        not start_url
        or has_configured_last_updated_filter(start_url)
        or type(prev_total) is not int
        or prev_total < 0
        or prior_by_field.get("missing_last_updated_count") != 0
    ):
        return None
    return start_url, prev_total


async def _probe_rest_collection(
    directory: Any,
    source_by_field: dict[str, Any],
    resource_type: str,
    prior_by_field: Mapping[str, Any],
    *,
    incumbent: IncumbentEditionState,
    source_ids: tuple[str, ...],
    allow_partial_or_delta: bool,
    timeout: int,
) -> CollectionIncrementalPlan:
    """Probe a REST FHIR collection and classify it as reuse, delta, or full scan."""
    prior_pair = _validated_rest_probe_prior(directory, source_by_field, resource_type, prior_by_field)
    if prior_pair is None:
        return CollectionIncrementalPlan(resource_type=resource_type, mode="full")
    start_url, prev_total = prior_pair
    current_total = await _fetch_bundle_count(directory, source_by_field, build_count_probe_url(start_url), timeout)
    if current_total is None:
        return CollectionIncrementalPlan(resource_type=resource_type, mode="full")
    if prev_total == 0 and current_total == 0 and incumbent.resource_counts_by_type.get(resource_type, 0) == 0:
        return CollectionIncrementalPlan(resource_type, "reuse", 0, None, dict(prior_by_field), {"current_total": 0})
    prev_max_lu = normalize_utc_timestamp(prior_by_field.get("max_last_updated"))
    if prev_max_lu is None:
        return CollectionIncrementalPlan(resource_type=resource_type, mode="full")
    gt_total = await _fetch_bundle_count(
        directory, source_by_field, build_count_probe_url(start_url, gt_last_updated=prev_max_lu), timeout
    )
    if gt_total is None:
        return CollectionIncrementalPlan(resource_type=resource_type, mode="full")
    if current_total == prev_total and gt_total == 0:
        overlap_since = format_utc_instant(
            parse_utc_instant(prev_max_lu) - dt.timedelta(seconds=configured_delta_overlap_seconds())
        )
        reuse_plan = await _reuse_plan_if_overlap_unchanged(
            directory,
            source_by_field,
            prior_by_field,
            incumbent,
            source_ids,
            verify_ctx=_OverlapVerifyContext(resource_type, start_url, overlap_since, prev_max_lu, timeout),
            current_total=current_total,
        )
        if reuse_plan is not None:
            recheck_total = await _fetch_bundle_count(
                directory, source_by_field, build_count_probe_url(start_url), timeout
            )
            if recheck_total != current_total:
                return CollectionIncrementalPlan(resource_type=resource_type, mode="full")
            return reuse_plan
    return _build_delta_or_full_rest_plan(
        resource_type,
        prior_by_field,
        incumbent=incumbent,
        source_ids=source_ids,
        allow_partial_or_delta=allow_partial_or_delta,
        current_total=current_total,
        gt_total=gt_total,
        prev_max_lu=prev_max_lu,
    )


def _active_bulk_http_session(directory: Any) -> Any:
    session_var = getattr(directory, "_SOURCE_HTTP_SESSION", None)
    if session_var is not None and hasattr(session_var, "get"):
        return session_var.get(None)
    return None


@dataclass(frozen=True)
class _BulkProbeContext:
    resource_type: str
    ordinal: int
    requires_access_token: bool | None
    timeout: int


async def _probe_single_bulk_validator(
    directory: Any,
    session: Any,
    source_by_field: dict[str, Any],
    output_url: str,
    probe_ctx: _BulkProbeContext,
) -> dict[str, Any] | None:
    output_url_sha256 = stable_bulk_output_url_sha256(output_url)
    if output_url_sha256 is None:
        return None
    try:
        status_code, headers_by_lc, probe_error = await directory._bulk_http_probe_output(
            session,
            source_by_field,
            output_url,
            requires_access_token=probe_ctx.requires_access_token,
            timeout=min(max(5, probe_ctx.timeout), 30),
            expected_etag=None,
        )
        if probe_error or status_code != 206:
            return None
        validator = directory._bulk_output_validator_from_probe(output_url, headers_by_lc)
    except Exception:
        return None
    if not is_strong_etag(validator.etag):
        return None
    return {
        "ordinal": probe_ctx.ordinal,
        "resource_type": probe_ctx.resource_type,
        "etag": str(validator.etag).strip(),
        "content_length": int(validator.content_length_bytes),
        "output_url_sha256": output_url_sha256,
    }


def _normalized_prior_bulk_outputs(prior_outputs: list[Any], resource_type: str) -> list[dict[str, Any]] | None:
    normalized_items: list[dict[str, Any]] = []
    for idx, raw_item in enumerate(prior_outputs):
        if not isinstance(raw_item, Mapping):
            return None
        stored_type = raw_item.get("resource_type")
        stored_ord = raw_item.get("ordinal")
        etag = raw_item.get("etag")
        length = raw_item.get("content_length")
        url_sha256 = raw_item.get("output_url_sha256")
        if (
            stored_type != resource_type
            or stored_ord != idx
            or not is_strong_etag(etag)
            or type(length) is not int
            or not is_sha256_hex(url_sha256)
        ):
            return None
        normalized_items.append(
            {
                "ordinal": idx,
                "resource_type": resource_type,
                "etag": str(etag).strip(),
                "content_length": length,
                "output_url_sha256": str(url_sha256),
            }
        )
    return normalized_items


async def _probe_bulk_collection(
    directory: Any,
    source_by_field: dict[str, Any],
    resource_type: str,
    prior_by_field: Mapping[str, Any],
    timeout: int,
) -> CollectionIncrementalPlan:
    raw_prior_outputs = prior_by_field.get("outputs")
    if not isinstance(raw_prior_outputs, list) or not raw_prior_outputs:
        return CollectionIncrementalPlan(resource_type=resource_type, mode="full")
    expected_outputs = _normalized_prior_bulk_outputs(raw_prior_outputs, resource_type)
    start_url = directory._bulk_export_start_url(source_by_field, resource_type)
    session = _active_bulk_http_session(directory)
    model = directory.RESOURCE_MODELS_BY_TYPE.get(resource_type)
    if expected_outputs is None or not start_url or session is None or model is None:
        return CollectionIncrementalPlan(resource_type=resource_type, mode="full")
    try:
        outputs_tuple = await directory._legacy_bulk_export_outputs(
            session, source_by_field, resource_type, model, start_url, min(max(10, timeout), 45), lambda: _noop_async()
        )
    except TypeError, ValueError, RuntimeError:
        return CollectionIncrementalPlan(resource_type=resource_type, mode="full")
    if not isinstance(outputs_tuple, tuple) or len(outputs_tuple) != 3:
        return CollectionIncrementalPlan(resource_type=resource_type, mode="full")
    output_urls = outputs_tuple[0]
    requires_token = outputs_tuple[1] if isinstance(outputs_tuple[1], bool) else None
    if not isinstance(output_urls, list) or len(output_urls) != len(expected_outputs):
        return CollectionIncrementalPlan(resource_type=resource_type, mode="full")
    observed_validators: list[dict[str, Any]] = []
    for ordinal, output_url in enumerate(output_urls):
        validator_by_key = await _probe_single_bulk_validator(
            directory,
            session,
            source_by_field,
            output_url,
            _BulkProbeContext(resource_type, ordinal, requires_token, timeout),
        )
        if validator_by_key is None:
            return CollectionIncrementalPlan(resource_type=resource_type, mode="full")
        observed_validators.append(validator_by_key)
    if observed_validators == expected_outputs:
        return CollectionIncrementalPlan(
            resource_type=resource_type,
            mode="reuse",
            prior_baseline_by_field=dict(prior_by_field),
            probe_summary_by_field={"outputs": len(observed_validators)},
        )
    return CollectionIncrementalPlan(resource_type=resource_type, mode="full")


async def _noop_async() -> None:
    return None


def _should_rescan_practitioner_for_date(
    directory: Any,
    resource_type: str,
    incumbent: IncumbentEditionState,
    target_projection_as_of: str | None,
) -> bool:
    semantic_checker = getattr(directory, "is_semantic_resource_hash_contract", None)
    is_semantic = bool(semantic_checker(incumbent.resource_hash_contract)) if callable(semantic_checker) else True
    return bool(
        resource_type == "Practitioner"
        and is_semantic
        and target_projection_as_of is not None
        and incumbent.semantic_projection_as_of != target_projection_as_of
    )


@dataclass(frozen=True)
class _SelectedCollectionProbeSpec:
    allow_partial: bool
    is_bulk: bool
    timeout: int
    target_projection_as_of: str | None = None


async def _probe_selected_collections(
    directory: Any,
    primary_source: dict[str, Any],
    selected_tuple: tuple[str, ...],
    incumbent: IncumbentEditionState,
    source_ids_tuple: tuple[str, ...],
    probe_spec: _SelectedCollectionProbeSpec,
) -> dict[str, CollectionIncrementalPlan]:
    prior_resources_by_type = _json_dict(incumbent.baseline_by_key.get("resources"))
    plans_by_resource: dict[str, CollectionIncrementalPlan] = {}
    expected_mode = "bulk_etag" if probe_spec.is_bulk else "rest_last_updated"
    for resource_type in selected_tuple:
        prior_entry = _json_dict(prior_resources_by_type.get(resource_type))
        if (
            not prior_entry
            or prior_entry.get("mode") != expected_mode
            or _should_rescan_practitioner_for_date(
                directory, resource_type, incumbent, probe_spec.target_projection_as_of
            )
        ):
            plans_by_resource[resource_type] = CollectionIncrementalPlan(resource_type=resource_type, mode="full")
            continue
        if probe_spec.is_bulk:
            plan_item = await _probe_bulk_collection(
                directory, dict(primary_source), resource_type, prior_entry, probe_spec.timeout
            )
        else:
            plan_item = await _probe_rest_collection(
                directory,
                dict(primary_source),
                resource_type,
                prior_entry,
                incumbent=incumbent,
                source_ids=source_ids_tuple,
                allow_partial_or_delta=probe_spec.allow_partial,
                timeout=probe_spec.timeout,
            )
        plans_by_resource[resource_type] = plan_item
    return plans_by_resource


@dataclass(frozen=True)
class IncrementalPlanningOptions:
    """Parameters governing pre-download incremental eligibility."""

    is_force_reimport: bool
    per_resource_limit: int
    page_limit: int
    linked_resource_limit: int
    retry_of_run_id: str | None
    import_completion: Any
    bulk_export: bool | None
    timeout: int
    is_publish_source_dataset_only: bool = False
    is_deferred_materialization: bool = True
    is_stale_cleanup: bool = False
    semantic_projection_as_of: str | None = None


def _eligible_endpoint_id(
    directory: Any,
    source_records: list[dict[str, Any]],
    options: IncrementalPlanningOptions,
) -> str | None:
    if (
        options.is_force_reimport
        or options.is_publish_source_dataset_only
        or not options.is_deferred_materialization
        or options.is_stale_cleanup
        or not source_records
        or options.per_resource_limit > 0
        or options.page_limit > 0
        or options.linked_resource_limit > 0
        or options.retry_of_run_id is not None
        or options.import_completion is not None
        or not all(_is_standard_incremental_source(directory, src_rec) for src_rec in source_records)
    ):
        return None
    endpoint_ids = {
        str(src_rec.get("endpoint_id") or "").strip()
        for src_rec in source_records
        if str(src_rec.get("endpoint_id") or "").strip()
    }
    return next(iter(endpoint_ids)) if len(endpoint_ids) == 1 else None


def _extract_group_source_ids(source_records: list[dict[str, Any]]) -> tuple[str, ...]:
    return tuple(
        sorted(
            {
                str(src_rec["source_id"])
                for src_rec in source_records
                if isinstance(src_rec.get("source_id"), str) and src_rec["source_id"]
            }
        )
    )


def _resolve_effective_bulk_transport(
    directory: Any,
    primary_source: dict[str, Any],
    options: IncrementalPlanningOptions,
) -> bool | None:
    """Resolve effective transport, declining planning when durable Bulk checkpoint context is pending."""
    checkpoint_ctx = primary_source.get("_pagination_checkpoint_context")
    selector = getattr(directory, "_source_bulk_export_selection", None)
    if callable(selector):
        selection = selector(
            primary_source,
            bool(options.bulk_export),
            per_resource_limit=0,
            checkpoint_context=checkpoint_ctx,
        )
        cp_required = getattr(directory, "BULK_EXPORT_SELECTION_CHECKPOINT_REQUIRED", "checkpoint_required")
        if selection == cp_required:
            return None
        effective_val = getattr(directory, "BULK_EXPORT_SELECTION_EFFECTIVE", "effective")
        return bool(selection == effective_val)
    return bool(directory._is_source_bulk_export_effective(primary_source, options.bulk_export, per_resource_limit=0))


async def plan_incremental_source_group(
    directory: Any,
    source_records: list[dict[str, Any]],
    resources: list[str],
    options: IncrementalPlanningOptions,
) -> SourceGroupIncrementalPlan | None:
    """Probe upstream and return an incremental plan, or None when full acquisition is required."""
    endpoint_id = _eligible_endpoint_id(directory, source_records, options)
    if endpoint_id is None:
        return None
    incumbent = await load_incumbent_edition_state(directory, endpoint_id)
    if incumbent is None:
        return None
    primary_source = source_records[0]
    selected_resources = tuple(sorted(set(resources)))
    source_ids = _extract_group_source_ids(source_records)
    expected_contract = acquisition_contract_sha256(
        endpoint_id=incumbent.endpoint_id,
        source_ids=source_ids,
        selected_resources=selected_resources,
        resource_hash_contract=incumbent.resource_hash_contract,
    )
    if not _is_baseline_fresh_and_matching(
        incumbent,
        expected_contract_sha256=expected_contract,
        selected_resources=selected_resources,
        resource_hash_contract=incumbent.resource_hash_contract,
    ):
        return None
    is_bulk = _resolve_effective_bulk_transport(directory, primary_source, options)
    if is_bulk is None:
        return None
    can_reuse_partial = can_reuse_partial_collections(directory, primary_source, list(selected_resources))
    probe_spec = _SelectedCollectionProbeSpec(
        can_reuse_partial, is_bulk, options.timeout, options.semantic_projection_as_of
    )
    plans_by_resource = await _probe_selected_collections(
        directory, primary_source, selected_resources, incumbent, source_ids, probe_spec
    )
    is_all_unchanged = all(plan_item.mode == "reuse" for plan_item in plans_by_resource.values())
    if not is_all_unchanged and not can_reuse_partial:
        return None
    return SourceGroupIncrementalPlan(incumbent, utc_now_iso(), plans_by_resource, is_all_unchanged)


def _record_unchanged_audit_metrics(
    cancel_ctx: Mapping[str, Any] | None,
    plan: SourceGroupIncrementalPlan,
    source_ids: list[str],
) -> None:
    from process.provider_directory_incremental_baseline import (
        SOURCE_ACQUISITION_UNCHANGED_METRIC_KEY,
        SOURCE_UPDATE_CHECK_METRIC_KEY,
    )

    if not isinstance(cancel_ctx, Mapping) or not isinstance(cancel_ctx.get("context"), dict):
        return
    incumbent = plan.incumbent
    audit_by_key = cancel_ctx["context"].setdefault("audit", {})
    prior_checked = audit_by_key.get("unchanged_checked_source_ids")
    merged_checked = sorted({*(prior_checked if isinstance(prior_checked, list) else ()), *source_ids})
    audit_by_key["unchanged_checked_source_ids"] = merged_checked
    audit_by_key[SOURCE_ACQUISITION_UNCHANGED_METRIC_KEY] = {
        "version": 1,
        "reason": "pre_download_unchanged",
        "checked_at": plan.checked_at,
        "endpoint_id": incumbent.endpoint_id,
        "source_ids": list(source_ids),
        "incumbent_dataset_id": incumbent.dataset_id,
        "incumbent_dataset_hash": incumbent.dataset_hash,
        "incumbent_schema_name": incumbent.schema_name,
        "resource_counts": dict(incumbent.resource_counts_by_type),
    }
    audit_by_key[SOURCE_UPDATE_CHECK_METRIC_KEY] = {
        "version": 1,
        "checked_at": plan.checked_at,
        "outcome": "unchanged_pre_download",
        "endpoint_id": incumbent.endpoint_id,
        "source_ids": list(source_ids),
        "dataset_id": incumbent.dataset_id,
        "dataset_hash": incumbent.dataset_hash,
        "force_reimport": False,
    }


def _unchanged_group_result(
    plan: SourceGroupIncrementalPlan,
    source_ids: list[str],
    resources: list[str],
    resource_completion_by_type: dict[str, set[str]] | None,
    cancel_ctx: Mapping[str, Any] | None,
) -> tuple[
    list[str],
    dict[str, dict[str, Any]],
    dict[str, int],
    dict[str, int],
    dict[str, Any],
    dict[str, int],
    dict[str, set[str]],
]:
    """Build the short-circuited acquisition result and audit receipt when all collections match incumbent."""
    incumbent = plan.incumbent
    diagnostics_by_type: dict[str, dict[str, Any]] = {}
    for resource_type in sorted(set(resources)):
        if resource_completion_by_type is not None:
            resource_completion_by_type.setdefault(resource_type, set()).update(source_ids)
        diagnostics_by_type[resource_type] = {
            "complete": True,
            "collection_complete": True,
            "plan_graph_complete": False,
            "bounded": False,
            "error": None,
            "fetch_mode": "unchanged_pre_download",
            "pages_fetched": 0,
            "rows_fetched": incumbent.resource_counts_by_type.get(resource_type, 0),
            "rows_written": 0,
        }
    _record_unchanged_audit_metrics(cancel_ctx, plan, source_ids)
    return source_ids, diagnostics_by_type, {}, {}, {}, {}, {}


async def resolve_group_incremental_execution(
    directory: Any,
    source_records: list[dict[str, Any]],
    resources: list[str],
    options: IncrementalPlanningOptions,
    *,
    run_id: str | None,
    resource_completion_by_type: dict[str, set[str]] | None,
    cancel_ctx: Mapping[str, Any] | None,
) -> tuple[list[dict[str, Any]], Any | None]:
    """Return annotated source records, plus a short-circuited group result when unchanged."""
    from process.provider_directory_incremental_baseline import record_source_update_check_timestamp

    group_plan = await plan_incremental_source_group(directory, source_records, resources, options)
    if group_plan is None:
        return source_records, None
    source_ids = sorted(
        {
            str(src_rec["source_id"])
            for src_rec in source_records
            if isinstance(src_rec.get("source_id"), str) and src_rec["source_id"]
        }
    )
    if group_plan.is_all_unchanged:
        await record_source_update_check_timestamp(directory.db, directory._schema(), source_ids, run_id=run_id)
        return source_records, _unchanged_group_result(
            group_plan, source_ids, resources, resource_completion_by_type, cancel_ctx
        )
    annotated_records = [{**src_map, "_incremental_group_plan": group_plan} for src_map in source_records]
    return annotated_records, None


def planning_options_from_task(
    cancel_task_by_key: Mapping[str, Any] | None,
    *,
    defer_typed_materialization: bool,
    stale_cleanup: bool,
    per_resource_limit: int,
    page_limit: int,
    linked_resource_limit: int,
    bulk_export: bool | None,
    timeout: int,
) -> IncrementalPlanningOptions:
    """Build IncrementalPlanningOptions from active import task parameters."""
    task_map = cancel_task_by_key if isinstance(cancel_task_by_key, Mapping) else {}
    raw_retry = task_map.get("retry_of_run_id")
    retry_str = raw_retry.strip() if isinstance(raw_retry, str) and raw_retry.strip() else None
    raw_as_of = task_map.get("semantic_projection_as_of")
    target_as_of = (
        raw_as_of.strip()
        if isinstance(raw_as_of, str) and raw_as_of.strip()
        else dt.datetime.now(dt.UTC).date().isoformat()
    )
    return IncrementalPlanningOptions(
        is_force_reimport=bool(task_map.get("force_reimport", False)),
        is_publish_source_dataset_only=bool(task_map.get("publish_source_dataset_only", False)),
        is_deferred_materialization=defer_typed_materialization,
        is_stale_cleanup=stale_cleanup,
        per_resource_limit=per_resource_limit,
        page_limit=page_limit,
        linked_resource_limit=linked_resource_limit,
        retry_of_run_id=retry_str,
        import_completion=task_map.get("import_completion"),
        bulk_export=bulk_export,
        timeout=timeout,
        semantic_projection_as_of=target_as_of,
    )
