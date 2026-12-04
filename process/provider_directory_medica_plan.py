# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Network discovery, smart mega-network cover planning, and compact-v2 pre-prep for Medica."""

from __future__ import annotations

import asyncio
import functools
import logging
from dataclasses import dataclass
from typing import Any

from process import provider_directory_medica as medica

_LOGGER = logging.getLogger(__name__)
_COMPACT_V2_CHUNK_ROWS = 4_096
_MEGA_NETWORK_THRESHOLD = 200_000
_MEGA_SAMPLE_OFFSETS = (0.0, 0.25, 0.50, 0.75, 0.999)
_UNFILTERED_SAMPLE_OFFSETS = (
    0,
    250_000,
    500_000,
    750_000,
    1_000_000,
    1_250_000,
    1_500_000,
    1_750_000,
    2_000_000,
    2_250_000,
)
_MAX_ORG_TYPE_CEILING = medica.WINDOW_SIZE * 32
_MAX_AFFILIATION_CEILING = medica.WINDOW_SIZE * 200
_MAX_ROLE_NETWORK_CEILING = medica.WINDOW_SIZE * 200
_NETWORK_EXTENSION_SUFFIX = "network-reference"


@dataclass(frozen=True)
class CompactV2FastPath:
    """Validated parameters allowing off-lock compact-v2 and proof-shard pre-preparation."""

    source_id: str
    dataset_id: str
    endpoint_id: str
    acquisition_root_run_id: str
    source_ids: tuple[str, ...]
    resource_hash_contract: str
    semantic_projection_as_of: str | None
    partial_progress: Any
    group_key: Any


@dataclass(frozen=True)
class PreparedCompactChunk:
    """One single-family pre-prepared compact-v2 batch and its content-addressed proof shard."""

    model: type
    rows: list[dict[str, Any]]
    prepared_v2: Any
    built_proof: tuple[dict[str, Any], bytes]


def detect_compact_v2_fast_path(directory: Any, request: Any) -> CompactV2FastPath | None:
    """Enable off-lock compact-v2 pre-preparation only on live deferred source-storage runs."""
    handler = request.row_batch_handler
    if (
        request.retain_rows
        or handler is None
        or not directory.is_source_storage_required()
        or not isinstance(handler, functools.partial)
        or getattr(handler.func, "__name__", None) != "persist_batch"
    ):
        return None
    scan_runner = getattr(handler.func, "__self__", None)
    options = getattr(scan_runner, "options", None)
    if (
        scan_runner is None
        or options is None
        or not getattr(options, "deferred_materialization", False)
        or getattr(options, "stale_cleanup", True)
        or getattr(options, "linked_resource_limit", 0) > 0
        or getattr(options, "scan_role_reverse_lookup_planned", False)
        or not callable(getattr(scan_runner, "partial_progress", None))
    ):
        return None
    dataset_scope = directory._endpoint_dataset_write_scope(request.source_record)
    checkpoint_ctx = request.checkpoint_context
    if (
        dataset_scope is None
        or not dataset_scope.dataset_id
        or not dataset_scope.resource_hash_contract
        or checkpoint_ctx is None
        or getattr(checkpoint_ctx, "dataset_id", None) != dataset_scope.dataset_id
        or not getattr(checkpoint_ctx, "endpoint_id", None)
        or not getattr(checkpoint_ctx, "acquisition_root_run_id", None)
        or not getattr(checkpoint_ctx, "source_ids", None)
    ):
        return None
    return CompactV2FastPath(
        source_id=str(request.source_record["source_id"]),
        dataset_id=str(dataset_scope.dataset_id),
        endpoint_id=str(checkpoint_ctx.endpoint_id),
        acquisition_root_run_id=str(checkpoint_ctx.acquisition_root_run_id),
        source_ids=tuple(checkpoint_ctx.source_ids),
        resource_hash_contract=str(dataset_scope.resource_hash_contract),
        semantic_projection_as_of=dataset_scope.semantic_projection_as_of,
        partial_progress=scan_runner.partial_progress,
        group_key=scan_runner.group_key,
    )


def prepare_compact_v2_chunks(
    directory: Any,
    fast_path: CompactV2FastPath,
    deduped_by_model: dict[type, list[dict[str, Any]]],
) -> list[PreparedCompactChunk]:
    """Build single-family compact-v2 segments and proof shards off the event loop and write lock."""
    from process.provider_directory_compact_v2 import prepare_v2_batch_rows
    from process.provider_directory_proof_store import build_dataset_proof_shard

    chunks: list[PreparedCompactChunk] = []
    source_ids_list = list(fast_path.source_ids)
    for model, model_rows in deduped_by_model.items():
        if not model_rows:
            continue
        compat_rows = directory._rows_for_compatibility_source(model_rows, fast_path.source_id)
        compat_rows = directory._resource_rows_with_location_contacts(model, compat_rows)
        retained_rows = directory._endpoint_dataset_resource_rows(
            model,
            compat_rows,
            dataset_id=fast_path.dataset_id,
            resource_hash_contract=fast_path.resource_hash_contract,
        )
        retained_rows = directory.merged_role_rows(retained_rows, compat_rows, fast_path.resource_hash_contract)
        if not retained_rows:
            continue
        directory._assert_practitioner_semantic_projection_as_of(
            model,
            compat_rows,
            fast_path.resource_hash_contract,
            fast_path.semantic_projection_as_of,
        )
        for offset in range(0, len(retained_rows), _COMPACT_V2_CHUNK_ROWS):
            slice_rows = retained_rows[offset : offset + _COMPACT_V2_CHUNK_ROWS]
            built_proof = build_dataset_proof_shard(
                slice_rows,
                dataset_id=fast_path.dataset_id,
                endpoint_id=fast_path.endpoint_id,
                acquisition_root_run_id=fast_path.acquisition_root_run_id,
                source_ids=source_ids_list,
                resource_hash_contract=fast_path.resource_hash_contract,
            )
            prepared_v2 = prepare_v2_batch_rows(fast_path.dataset_id, slice_rows)
            chunks.append(
                PreparedCompactChunk(
                    model=model,
                    rows=slice_rows,
                    prepared_v2=prepared_v2,
                    built_proof=built_proof,
                )
            )
    return chunks


def _extract_bundle_organizations(directory: Any, bundle: dict[str, Any]) -> list[dict[str, Any]]:
    entries = directory._bundle_entries(bundle)
    return [
        entry
        for entry in entries
        if isinstance(entry.get("resource"), dict) and entry["resource"].get("resourceType") == "Organization"
    ]


async def _fetch_organization_list_page(
    runner: Any,
    url: str,
    page_index: int,
    *,
    cursor_prefix: str,
    allow_fast_empty: bool = False,
) -> tuple[list[dict[str, Any]] | None, str | None, Any]:
    """Fetch one Organization discovery page, retrying slow or unexpected empty continuations."""
    from process import provider_directory_medica_partition as medica_partition

    confirmed_fast_empties = 0
    for attempt in range(3):
        cursor_key = f"{cursor_prefix}:{page_index}" + (f":r{attempt}" if attempt else "")
        outcome = await runner._fetch_url(url, cursor_key=cursor_key, is_data_page=True)
        runner.source_fetch_elapsed_ms += outcome.elapsed_ms
        if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
            return None, None, outcome
        org_entries = _extract_bundle_organizations(runner.directory, outcome.bundle)
        try:
            resolved_next = medica.next_link(runner.directory, runner.request.source_record, url, outcome.bundle)
        except ValueError as exc:
            return None, None, medica_partition._PageFetchOutcome(None, None, str(exc), 0)
        if org_entries or resolved_next is not None:
            return org_entries, resolved_next, None
        if allow_fast_empty and outcome.elapsed_ms < medica_partition._SUSPECT_TIMEOUT_MS:
            return [], None, None
        confirmed_fast_empties = (
            confirmed_fast_empties + 1 if outcome.elapsed_ms < medica_partition._SUSPECT_TIMEOUT_MS else 0
        )
        if confirmed_fast_empties >= 2:
            return [], None, None
        if attempt < 2 and await medica_partition._is_stopped_during_sleep(
            runner.stop_event, medica_partition._FALSE_EMPTY_RETRY_DELAYS[attempt]
        ):
            return None, None, medica_partition._PageFetchOutcome(None, None, "medica_scan_stopped", 0)
    return None, None, medica_partition._PageFetchOutcome(None, None, "medica_network_discovery_incomplete", 0)


async def discover_networks(
    runner: Any,
) -> tuple[list[dict[str, Any]] | None, list[str] | None, Any]:
    """Fetch all Medica Plan-Net network Organizations via Organization?type=ntwk."""
    from process import provider_directory_medica_partition as medica_partition

    url: str | None = medica.build_network_list_url(runner.effective_page_count)
    seen_urls: set[str] = set()
    network_entries: list[dict[str, Any]] = []
    network_raw_ids: list[str] = []
    seen_raw_ids: set[str] = set()
    page_index = 0
    while url:
        if url in seen_urls:
            return None, None, medica_partition._PageFetchOutcome(None, None, "medica_network_discovery_loop", 0)
        seen_urls.add(url)
        org_entries, resolved_next, failure = await _fetch_organization_list_page(
            runner, url, page_index, cursor_prefix="ntwk-discovery"
        )
        if failure is not None or org_entries is None:
            return None, None, failure
        for entry in org_entries:
            raw_id = entry["resource"].get("id")
            if isinstance(raw_id, str) and raw_id and raw_id not in seen_raw_ids:
                seen_raw_ids.add(raw_id)
                network_raw_ids.append(raw_id)
                network_entries.append(entry)
        url = resolved_next
        page_index += 1
    if not network_raw_ids:
        return None, None, medica_partition._PageFetchOutcome(None, None, "medica_network_discovery_empty", 0)
    return network_entries, network_raw_ids, None


def _collect_insurer_ids(network_entries: list[dict[str, Any]]) -> set[str]:
    insurer_raw_ids: set[str] = set(medica.INSURER_RAW_IDS)
    for entry in network_entries:
        part_of_ref = (entry["resource"].get("partOf") or {}).get("reference")
        if isinstance(part_of_ref, str) and part_of_ref.startswith("Organization/"):
            raw_parent = part_of_ref.split("/", 1)[1].strip()
            if raw_parent:
                insurer_raw_ids.add(raw_parent)
    return insurer_raw_ids


def _parse_org_entry(runner: Any, entry: dict[str, Any], source_url: str) -> dict[str, Any] | None:
    parsed = runner.directory.parse_fhir_resource(
        runner.request.source_record["source_id"],
        entry["resource"],
        resource_url=runner.directory._clean_text(entry.get("fullUrl")),
        acquisition=runner.directory._rest_bundle_acquisition(entry, source_url, runner.request.source_record),
        run_id=runner.request.run_id,
        normalize_location_contacts=False,
    )
    if parsed is not None and parsed[0] is runner.request.model:
        return parsed[1]
    return None


async def fetch_organization_seeds(
    runner: Any,
    network_entries: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]] | None, Any]:
    """Parse discovered network Organizations plus payer parent Organizations."""
    network_list_url = medica.build_network_list_url(runner.effective_page_count)
    payer_list_url = medica.build_payer_list_url(runner.effective_page_count)
    parsed_rows: list[dict[str, Any]] = []
    seen_insurer_ids: set[str] = set()
    for entry in network_entries:
        org_record = _parse_org_entry(runner, entry, network_list_url)
        if org_record is not None:
            parsed_rows.append(org_record)
    payer_entries, _next, payer_failure = await _fetch_organization_list_page(
        runner, payer_list_url, 0, cursor_prefix="payer-discovery", allow_fast_empty=True
    )
    if payer_failure is not None:
        return None, payer_failure
    for entry in payer_entries or ():
        raw_id = entry["resource"].get("id")
        if isinstance(raw_id, str) and raw_id:
            seen_insurer_ids.add(raw_id)
        org_record = _parse_org_entry(runner, entry, payer_list_url)
        if org_record is not None:
            parsed_rows.append(org_record)
    missing_insurers = sorted(_collect_insurer_ids(network_entries) - seen_insurer_ids)
    for raw_insurer_id in missing_insurers:
        read_url = medica.build_direct_read_url("Organization", raw_insurer_id)
        outcome = await runner._fetch_url(read_url, cursor_key=f"org-seed:{raw_insurer_id}", is_data_page=False)
        runner.source_fetch_elapsed_ms += outcome.elapsed_ms
        if outcome.is_deadline:
            return None, outcome
        if (
            outcome.status_code == 200
            and not outcome.error
            and isinstance(outcome.bundle, dict)
            and outcome.bundle.get("resourceType") == "Organization"
        ):
            org_record = _parse_org_entry(runner, {"resource": outcome.bundle, "fullUrl": read_url}, read_url)
            if org_record is not None:
                parsed_rows.append(org_record)
    return parsed_rows, None


async def probe_collection_total(
    runner: Any,
    *,
    resource_type: str,
    network_raw_id: str | None = None,
    org_type: str | None = None,
    cursor_key: str,
) -> tuple[int | None, Any]:
    """Read HealthSparq's Bundle.total for a filtered collection, retrying suspect slow zeros."""
    from process import provider_directory_medica_partition as medica_partition

    probe_url = medica.build_partition_url(
        resource_type,
        offset=0,
        page_count=1,
        network_raw_id=network_raw_id,
        org_type=org_type,
        include_related=False,
    )
    for attempt in range(3):
        outcome = await runner._fetch_url(
            probe_url,
            cursor_key=f"{cursor_key}:t{attempt}" if attempt else cursor_key,
            is_data_page=True,
        )
        runner.source_fetch_elapsed_ms += outcome.elapsed_ms
        if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
            return None, outcome
        raw_total = outcome.bundle.get("total")
        entries = runner.directory._bundle_entries(outcome.bundle)
        if isinstance(raw_total, int) and raw_total > 0:
            return raw_total, None
        if raw_total == 0 and not entries and outcome.elapsed_ms < medica_partition._SUSPECT_TIMEOUT_MS:
            return 0, None
        if entries:
            return None, None
        if attempt < 2 and await medica_partition._is_stopped_during_sleep(
            runner.stop_event, medica_partition._FALSE_EMPTY_RETRY_DELAYS[attempt]
        ):
            return None, medica_partition._PageFetchOutcome(None, None, "medica_scan_stopped", 0)
    return None, medica_partition._PageFetchOutcome(None, None, "medica_total_probe_incomplete", 0)


async def _resolve_ceiling(
    runner: Any,
    *,
    resource_type: str,
    network_raw_id: str | None = None,
    org_type: str | None = None,
    max_ceiling: int,
    cursor_prefix: str,
) -> tuple[int | None, Any]:
    total, failure = await probe_collection_total(
        runner,
        resource_type=resource_type,
        network_raw_id=network_raw_id,
        org_type=org_type,
        cursor_key=f"{cursor_prefix}:total",
    )
    if failure is not None:
        return None, failure
    if total is not None:
        return total, None
    return await runner._estimate_ceiling(
        network_raw_id=network_raw_id,
        org_type=org_type,
        initial_step=medica.WINDOW_SIZE,
        max_ceiling=max_ceiling,
        cursor_prefix=cursor_prefix,
    )


async def initialize_organization_plan(
    runner: Any,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]], Any]:
    """Seed payer/network Organizations and build type-partitioned prvgrp/fac windows."""
    network_entries, network_raw_ids, failure = await discover_networks(runner)
    if failure is not None or network_entries is None or network_raw_ids is None:
        return None, [], failure
    async with runner.runtime.network_ids_lock:
        runner.runtime.discovered_network_raw_ids = list(network_raw_ids)
    seed_rows, seed_failure = await fetch_organization_seeds(runner, network_entries)
    if seed_failure is not None or seed_rows is None:
        return None, [], seed_failure
    partitions: list[dict[str, Any]] = []
    totals_by_type: dict[str, int] = {}
    for org_type in medica.ORGANIZATION_SCAN_TYPES:
        ceiling, probe_failure = await _resolve_ceiling(
            runner,
            resource_type="Organization",
            org_type=org_type,
            max_ceiling=_MAX_ORG_TYPE_CEILING,
            cursor_prefix=f"org-{org_type}",
        )
        if probe_failure is not None or ceiling is None:
            return None, [], probe_failure
        totals_by_type[org_type] = ceiling
        if ceiling > 0:
            partitions.extend(
                medica.build_offset_partitions(
                    prefix=f"org-{org_type}",
                    org_type=org_type,
                    ceiling=ceiling,
                    window_size=medica.WINDOW_SIZE,
                )
            )
    if not partitions:
        partitions = medica.build_offset_partitions(
            prefix="org-prvgrp",
            org_type="prvgrp",
            ceiling=medica.WINDOW_SIZE,
            window_size=medica.WINDOW_SIZE,
        )
    plan_by_field = {
        "version": 1,
        "resource_type": "Organization",
        "page_count": runner.effective_page_count,
        "seeded_networks": True,
        "partitions": partitions,
    }
    _LOGGER.info(
        "Medica Organization plan ready: seed_networks=%s type_totals=%s partitions=%s",
        len(network_raw_ids),
        totals_by_type,
        len(partitions),
    )
    return plan_by_field, seed_rows, None


async def initialize_affiliation_plan(runner: Any) -> tuple[dict[str, Any] | None, Any]:
    """Build one unfiltered offset-partitioned OrganizationAffiliation scan plan."""
    ceiling, failure = await _resolve_ceiling(
        runner,
        resource_type="OrganizationAffiliation",
        max_ceiling=_MAX_AFFILIATION_CEILING,
        cursor_prefix="oa",
    )
    if failure is not None or ceiling is None:
        return None, failure
    partitions = medica.build_offset_partitions(
        prefix="oa",
        ceiling=max(medica.WINDOW_SIZE, ceiling),
        window_size=medica.WINDOW_SIZE,
    )
    plan_by_field = {
        "version": 1,
        "resource_type": "OrganizationAffiliation",
        "page_count": runner.effective_page_count,
        "partitions": partitions,
    }
    _LOGGER.info("Medica OrganizationAffiliation plan ready: total=%s partitions=%s", ceiling, len(partitions))
    return plan_by_field, None


def _role_network_raw_ids(resource: dict[str, Any]) -> set[str]:
    network_ids: set[str] = set()
    for extension in resource.get("extension") or ():
        if not isinstance(extension, dict):
            continue
        ext_url = extension.get("url")
        if not isinstance(ext_url, str) or not ext_url.endswith(_NETWORK_EXTENSION_SUFFIX):
            continue
        value_ref = extension.get("valueReference")
        ref_str = value_ref.get("reference") if isinstance(value_ref, dict) else None
        if isinstance(ref_str, str) and "/" in ref_str:
            network_id = ref_str.rsplit("/", 1)[-1].strip()
            if network_id:
                network_ids.add(network_id)
    return network_ids


def select_mega_network_cover(
    mega_totals: dict[str, int],
    sampled_rows: list[tuple[str, set[str]]],
) -> list[str]:
    """Select a minimal deterministic cover of mega networks covering every sampled role."""
    candidate_ids = sorted(mega_totals, key=lambda nid: (-mega_totals[nid], nid))
    if not candidate_ids:
        return []
    remaining_samples = [(owner_id, nets) for owner_id, nets in sampled_rows if nets]
    selected_ids: list[str] = []
    selected_set: set[str] = set()
    while remaining_samples:
        hits_by_network: dict[str, int] = {}
        for _owner_id, nets in remaining_samples:
            for network_id in nets:
                if network_id in mega_totals and network_id not in selected_set:
                    hits_by_network[network_id] = hits_by_network.get(network_id, 0) + 1
        if not hits_by_network:
            for owner_id, _nets in remaining_samples:
                if owner_id not in selected_set:
                    selected_ids.append(owner_id)
                    selected_set.add(owner_id)
            break
        best_id = max(
            hits_by_network,
            key=lambda nid: (hits_by_network[nid], mega_totals.get(nid, 0), nid),
        )
        selected_ids.append(best_id)
        selected_set.add(best_id)
        remaining_samples = [(owner_id, nets) for owner_id, nets in remaining_samples if best_id not in nets]
    if not selected_ids:
        return candidate_ids
    return selected_ids


async def _sample_mega_network(
    runner: Any,
    network_raw_id: str,
    total_rows: int,
) -> tuple[list[tuple[str, set[str]]], Any]:
    """Sample multiple offsets of one mega network to measure cross-network coverage."""
    sampled_rows: list[tuple[str, set[str]]] = []
    offsets = sorted(
        {
            min(max(0, total_rows - runner.effective_page_count), int(total_rows * ratio))
            for ratio in _MEGA_SAMPLE_OFFSETS
        }
    )
    for sample_index, offset in enumerate(offsets):
        sample_url = medica.build_partition_url(
            "PractitionerRole",
            offset=offset,
            page_count=runner.effective_page_count,
            network_raw_id=network_raw_id,
            include_related=False,
        )
        outcome = await runner._fetch_url(
            sample_url,
            cursor_key=f"mega-sample:{network_raw_id}:{sample_index}",
            is_data_page=True,
        )
        runner.source_fetch_elapsed_ms += outcome.elapsed_ms
        if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
            return [], outcome
        for entry in runner.directory._bundle_entries(outcome.bundle):
            resource = entry.get("resource")
            if isinstance(resource, dict) and resource.get("resourceType") == "PractitionerRole":
                nets = _role_network_raw_ids(resource)
                nets.add(network_raw_id)
                sampled_rows.append((network_raw_id, nets))
    return sampled_rows, None


async def _probe_role_totals(
    runner: Any,
    network_raw_ids: list[str],
) -> tuple[dict[str, int] | None, Any]:
    totals_by_network: dict[str, int] = {}
    failures: list[Any] = []

    async def _probe_one(network_raw_id: str) -> None:
        if failures or runner.stop_event.is_set():
            return
        code = network_raw_id.split("network-", 1)[-1]
        ceiling, err = await _resolve_ceiling(
            runner,
            resource_type="PractitionerRole",
            network_raw_id=network_raw_id,
            max_ceiling=_MAX_ROLE_NETWORK_CEILING,
            cursor_prefix=f"pr-net-{code}",
        )
        if err is not None or ceiling is None:
            if err is not None:
                failures.append(err)
            return
        totals_by_network[network_raw_id] = ceiling

    await asyncio.gather(*(_probe_one(raw_id) for raw_id in network_raw_ids))
    if failures:
        return None, failures[0]
    return totals_by_network, None


async def _sample_unfiltered_roles(
    runner: Any,
    regional_set: set[str],
    totals_by_mega: dict[str, int],
) -> list[tuple[str, set[str]]]:
    """Cross-check unfiltered PractitionerRole pages for mega-only roles."""
    sampled_rows: list[tuple[str, set[str]]] = []

    async def _sample_offset(offset: int) -> None:
        if runner.stop_event.is_set():
            return
        sample_url = medica.build_partition_url(
            "PractitionerRole",
            offset=offset,
            page_count=runner.effective_page_count,
            include_related=False,
        )
        outcome = await runner._fetch_url(sample_url, cursor_key=f"unfilt-sample:{offset}", is_data_page=True)
        runner.source_fetch_elapsed_ms += outcome.elapsed_ms
        if outcome.status_code != 200 or outcome.error or outcome.bundle is None:
            return
        for entry in runner.directory._bundle_entries(outcome.bundle):
            resource = entry.get("resource")
            if not isinstance(resource, dict) or resource.get("resourceType") != "PractitionerRole":
                continue
            nets = _role_network_raw_ids(resource)
            if nets & regional_set:
                continue
            mega_nets = nets & set(totals_by_mega)
            if mega_nets:
                owner = max(mega_nets, key=lambda nid: (totals_by_mega[nid], nid))
                sampled_rows.append((owner, mega_nets))

    await asyncio.gather(*(_sample_offset(offset) for offset in _UNFILTERED_SAMPLE_OFFSETS))
    return sampled_rows


async def _select_role_networks(
    runner: Any,
    totals_by_network: dict[str, int],
) -> tuple[list[str] | None, Any]:
    regional_ids = [nid for nid, total in totals_by_network.items() if 0 < total <= _MEGA_NETWORK_THRESHOLD]
    totals_by_mega = {nid: total for nid, total in totals_by_network.items() if total > _MEGA_NETWORK_THRESHOLD}
    if not totals_by_mega:
        return regional_ids, None
    sampled_rows: list[tuple[str, set[str]]] = []
    failures: list[Any] = []

    async def _sample_one(network_raw_id: str, total_rows: int) -> None:
        if failures or runner.stop_event.is_set():
            return
        rows, err = await _sample_mega_network(runner, network_raw_id, total_rows)
        if err is not None:
            failures.append(err)
            return
        sampled_rows.extend(rows)

    await asyncio.gather(*(_sample_one(nid, total) for nid, total in totals_by_mega.items()))
    if failures:
        return None, failures[0]
    sampled_rows.extend(await _sample_unfiltered_roles(runner, set(regional_ids), totals_by_mega))
    selected_mega = select_mega_network_cover(totals_by_mega, sampled_rows)
    _LOGGER.info(
        "Medica PractitionerRole mega cover: total_mega=%s selected_mega=%s regional=%s",
        len(totals_by_mega),
        selected_mega,
        len(regional_ids),
    )
    return [*selected_mega, *regional_ids], None


async def initialize_role_plan(runner: Any) -> tuple[dict[str, Any] | None, Any]:
    """Build PractitionerRole partitions covering all regional networks and a minimal mega cover."""
    network_raw_ids, failure = await runner._get_network_raw_ids()
    if failure is not None or network_raw_ids is None:
        return None, failure
    totals_by_network, probe_failure = await _probe_role_totals(runner, network_raw_ids)
    if probe_failure is not None or totals_by_network is None:
        return None, probe_failure
    selected_networks, cover_failure = await _select_role_networks(runner, totals_by_network)
    if cover_failure is not None or selected_networks is None:
        return None, cover_failure
    ordered_networks = sorted(
        selected_networks,
        key=lambda nid: (-totals_by_network.get(nid, 0), nid),
    )
    partitions: list[dict[str, Any]] = []
    for network_raw_id in ordered_networks:
        code = network_raw_id.split("network-", 1)[-1]
        partitions.extend(
            medica.build_offset_partitions(
                prefix=f"net-{code}",
                network_raw_id=network_raw_id,
                ceiling=max(medica.WINDOW_SIZE, totals_by_network.get(network_raw_id, medica.WINDOW_SIZE)),
                window_size=medica.WINDOW_SIZE,
            )
        )
    if not partitions:
        return None, None
    plan_by_field = {
        "version": 1,
        "resource_type": "PractitionerRole",
        "page_count": runner.effective_page_count,
        "partitions": partitions,
    }
    _LOGGER.info(
        "Medica PractitionerRole plan ready: selected_networks=%s partitions=%s",
        len(ordered_networks),
        len(partitions),
    )
    return plan_by_field, None
