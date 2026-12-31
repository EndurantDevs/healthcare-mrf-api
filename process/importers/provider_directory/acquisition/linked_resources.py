# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Linked FHIR resource reference extraction, fetching, and buffered persistence."""

from __future__ import annotations

import asyncio
import time
import urllib.parse
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from process import provider_directory_source_selection as source_selection
from process.importers.provider_directory.acquisition.http_fetch import _fetch_source_json
from process.importers.provider_directory.acquisition.pagination_links import (
    _bundle_entries,
    _rest_bundle_acquisition,
    _source_semantic_projection_as_of,
)
from process.importers.provider_directory.compat import (
    monolith_attr,
    monolith_logger,
    monolith_module,
    monolith_override,
)
from process.importers.provider_directory.options import (
    LinkedResourceRuntimeOptions,
    ProviderDirectoryResourceWriteOptions,
)
from process.importers.provider_directory.pagination.urls import DEFAULT_RESOURCES

__all__ = (
    "_LinkedResourceRowBuffer",
    "_absolute_linked_reference_url",
    "_consume_linked_resource_tasks",
    "_fetch_linked_resource_reference",
    "_fetch_linked_resource_row",
    "_import_linked_resource_rows",
    "_linked_endpoint_candidate_urls",
    "_linked_reference_candidates",
    "_linked_resource_candidate_urls",
    "_linked_resource_endpoint",
    "_linked_resource_import_plan",
    "_linked_resource_refs",
    "_linked_resource_row_buffer",
    "_reference_resource_key",
    "_row_linked_reference_candidates",
    "_row_reference_values",
    "_source_proof_resource_scope",
)


def _reference_resource_key(reference: str | None, expected_type: str) -> tuple[str, str] | None:
    clean_text = monolith_attr("_clean_text")
    reference = clean_text(reference)
    if not reference or expected_type not in monolith_attr("LINKED_RESOURCE_TYPES"):
        return None
    parsed = urllib.parse.urlsplit(reference)
    path = parsed.path if parsed.scheme or parsed.netloc else reference
    parts = [urllib.parse.unquote(part) for part in path.strip("/").split("/") if part]
    for idx, part in enumerate(parts):
        if part == expected_type and idx + 1 < len(parts):
            resource_id = clean_text(parts[idx + 1])
            return (expected_type, resource_id) if resource_id else None
    return None


def _absolute_linked_reference_url(reference: str | None) -> str | None:
    cleaned_reference = monolith_attr("_clean_text")(reference)
    if not cleaned_reference:
        return None
    parsed_reference = urllib.parse.urlsplit(cleaned_reference)
    if not (parsed_reference.scheme and parsed_reference.netloc):
        return None
    return urllib.parse.urlunsplit((parsed_reference.scheme, parsed_reference.netloc, parsed_reference.path, "", ""))


def _linked_resource_endpoint(
    source_record: Mapping[str, Any],
    resource_type: str,
    reference_field: str | None,
) -> str | None:
    clean_text = monolith_attr("_clean_text")
    if resource_type == "Organization" and reference_field == "network_refs":
        return clean_text(source_record.get("endpoint_network"))
    endpoint_field = monolith_attr("RESOURCE_ENDPOINT_FIELDS").get(resource_type)
    return clean_text(source_record.get(endpoint_field)) if endpoint_field else None


def _linked_endpoint_candidate_urls(
    endpoint: str | None,
    api_base: str,
    resource_id: str,
) -> list[str]:
    if not endpoint or monolith_attr("_is_placeholder_url")(endpoint):
        return []
    endpoint_url = endpoint
    parsed_endpoint = urllib.parse.urlsplit(endpoint)
    if not (parsed_endpoint.scheme and parsed_endpoint.netloc):
        endpoint_url = urllib.parse.urljoin(api_base.rstrip("/") + "/", endpoint) if api_base else ""
    if not endpoint_url:
        return []
    endpoint_with_count = monolith_attr("_url_with_count")(endpoint_url, 1)
    parsed_endpoint = urllib.parse.urlsplit(endpoint_with_count)
    endpoint_query = urllib.parse.parse_qsl(parsed_endpoint.query, keep_blank_values=True)
    if not any(key == "_id" for key, _value in endpoint_query):
        endpoint_query.append(("_id", resource_id))
    search_url = urllib.parse.urlunsplit(
        (
            parsed_endpoint.scheme,
            parsed_endpoint.netloc,
            parsed_endpoint.path,
            urllib.parse.urlencode(endpoint_query, doseq=True),
            parsed_endpoint.fragment,
        )
    )
    path_base = urllib.parse.urlunsplit(
        (parsed_endpoint.scheme, parsed_endpoint.netloc, parsed_endpoint.path.rstrip("/") + "/", "", "")
    )
    encoded_id = urllib.parse.quote(resource_id, safe="")
    return [search_url, urllib.parse.urljoin(path_base, encoded_id)]


def _linked_resource_candidate_urls(
    source_record: dict[str, Any],
    resource_type: str,
    resource_id: str,
    *,
    reference: str | None = None,
    reference_field: str | None = None,
) -> list[str]:
    """Build ordered, unique URLs for one linked resource."""
    candidate_urls: list[str] = []
    absolute_reference = monolith_override("_absolute_linked_reference_url", _absolute_linked_reference_url)(reference)
    if absolute_reference:
        candidate_urls.append(absolute_reference)
    api_base = monolith_attr("_canonical_base")(source_record.get("api_base"))
    endpoint = monolith_override("_linked_resource_endpoint", _linked_resource_endpoint)(
        source_record, resource_type, reference_field
    )
    candidate_urls.extend(
        monolith_override("_linked_endpoint_candidate_urls", _linked_endpoint_candidate_urls)(
            endpoint, api_base, resource_id
        )
    )
    if api_base:
        encoded_id = urllib.parse.quote(resource_id, safe="")
        candidate_urls.extend(
            (
                f"{api_base}/{resource_type}/{encoded_id}",
                f"{api_base}/{resource_type}?_id={encoded_id}&_count=1",
            )
        )
    return list(dict.fromkeys(candidate_urls))


def _row_reference_values(row: dict[str, Any], fields: tuple[str, ...]) -> list[str]:
    clean_text = monolith_attr("_clean_text")
    values: list[str] = []
    for field_name in fields:
        value = row.get(field_name)
        if isinstance(value, str):
            cleaned = clean_text(value)
            if cleaned:
                values.append(cleaned)
        elif isinstance(value, list):
            values.extend(str(item) for item in value if clean_text(item))
    return values


def _row_linked_reference_candidates(
    row: dict[str, Any],
    fields_by_target: dict[str, tuple[str, ...]],
) -> Iterable[tuple[str, str, str]]:
    row_ref_values = monolith_override("_row_reference_values", _row_reference_values)
    for target_resource_type, fields in fields_by_target.items():
        for field_name in fields:
            for reference in row_ref_values(row, (field_name,)):
                yield target_resource_type, reference, field_name


def _linked_reference_candidates(
    rows_by_resource: dict[str, list[dict[str, Any]]],
) -> Iterable[tuple[str, str, str]]:
    row_candidates = monolith_override("_row_linked_reference_candidates", _row_linked_reference_candidates)
    for source_resource_type, fields_by_target in monolith_attr("LINKED_REFERENCE_FIELDS").items():
        for row in rows_by_resource.get(source_resource_type, []):
            yield from row_candidates(row, fields_by_target)


def _linked_resource_refs(
    rows_by_resource: dict[str, list[dict[str, Any]]],
) -> list[tuple[str, str, str, str]]:
    refs: list[tuple[str, str, str, str]] = []
    seen_resource_keys: set[tuple[str, str]] = set()
    ref_key_fn = monolith_override("_reference_resource_key", _reference_resource_key)
    candidates_fn = monolith_override("_linked_reference_candidates", _linked_reference_candidates)
    for target_resource_type, reference, field_name in candidates_fn(rows_by_resource):
        key = ref_key_fn(reference, target_resource_type)
        if not key or key in seen_resource_keys:
            continue
        seen_resource_keys.add(key)
        refs.append((target_resource_type, key[1], reference, field_name))
    return refs


def _source_proof_resource_scope(
    source_record: Mapping[str, Any],
) -> frozenset[str] | None:
    """Return a resumed root's persisted linked-family allowance."""
    raw_scope = source_record.get("_proof_resource_scope")
    if raw_scope is None:
        return None
    default_resources = monolith_override("DEFAULT_RESOURCES", DEFAULT_RESOURCES)
    if type(raw_scope) is not list or not all(isinstance(entry, str) for entry in raw_scope):
        raise RuntimeError("provider_directory_endpoint_dataset_resource_scope_invalid")
    scope_entries: list[str] = [entry for entry in raw_scope if isinstance(entry, str)]
    if scope_entries != sorted(set(scope_entries)) or not set(scope_entries).issubset(default_resources):
        raise RuntimeError("provider_directory_endpoint_dataset_resource_scope_invalid")
    return frozenset(scope_entries)


async def _fetch_linked_resource_row(
    source_record: dict[str, Any],
    resource_type: str,
    resource_id: str,
    *,
    reference: str | None,
    reference_field: str | None = None,
    timeout: int,
    run_id: str | None,
) -> tuple[type, dict[str, Any]] | None:
    candidate_urls = monolith_override("_linked_resource_candidate_urls", _linked_resource_candidate_urls)(
        source_record, resource_type, resource_id, reference=reference, reference_field=reference_field
    )
    fetch_source_json = monolith_override("_fetch_source_json", _fetch_source_json)
    bundle_entries_fn = monolith_override("_bundle_entries", _bundle_entries)
    rest_acquisition = monolith_override("_rest_bundle_acquisition", _rest_bundle_acquisition)
    as_of_fn = monolith_override("_source_semantic_projection_as_of", _source_semantic_projection_as_of)
    acquisition_cls = monolith_attr("FHIRAcquisitionContext")
    parse_resource = monolith_attr("parse_fhir_resource")
    types_by_model = monolith_attr("RESOURCE_TYPES_BY_MODEL")
    for url in candidate_urls:
        status_code, response_payload, error, _elapsed = await fetch_source_json(source_record, url, timeout=timeout)
        if status_code != 200 or error or not response_payload:
            continue
        resource_payload = response_payload
        acquisition = acquisition_cls(
            self_url=url, fetch_url=url, fetch_mode="rest_read", semantic_projection_as_of=as_of_fn(source_record)
        )
        if response_payload.get("resourceType") == "Bundle":
            entries = bundle_entries_fn(response_payload)
            bundle_entry = entries[0] if entries else None
            resource_payload = bundle_entry["resource"] if bundle_entry else {}
            if bundle_entry:
                acquisition = rest_acquisition(bundle_entry, url, source_record)
        parsed = parse_resource(
            source_record["source_id"], resource_payload, resource_url=url, acquisition=acquisition, run_id=run_id
        )
        if parsed and types_by_model.get(parsed[0]) == resource_type and parsed[1].get("resource_id") == resource_id:
            return parsed
    return None


def _linked_resource_import_plan(
    source_record: dict[str, Any],
    rows_by_resource: dict[str, list[dict[str, Any]]],
    per_source_limit: int,
) -> tuple[set[tuple[str, Any]], list[tuple[str, str, str, str]]]:
    """Return existing keys and the bounded linked-reference fetch plan."""
    existing_resource_keys = {
        (resource_type, resource_row.get("resource_id"))
        for resource_type, resource_rows in rows_by_resource.items()
        for resource_row in resource_rows
        if resource_row.get("resource_id")
    }
    linked_references: list[tuple[str, str, str, str]] = []
    proof_resource_scope = monolith_override("_source_proof_resource_scope", _source_proof_resource_scope)(
        source_record
    )
    for linked_reference in monolith_override("_linked_resource_refs", _linked_resource_refs)(rows_by_resource):
        resource_type, resource_id, _reference, _reference_field = linked_reference
        if len(linked_references) >= per_source_limit:
            break
        if proof_resource_scope is not None and resource_type not in proof_resource_scope:
            continue
        if (resource_type, resource_id) not in existing_resource_keys:
            linked_references.append(linked_reference)
    return existing_resource_keys, linked_references


async def _fetch_linked_resource_reference(
    source_record: dict[str, Any],
    linked_reference: tuple[str, str, str, str],
    semaphore: asyncio.Semaphore,
    *,
    timeout: int,
    run_id: str | None,
) -> tuple[str, type, dict[str, Any]] | None:
    """Fetch one linked reference under the shared concurrency bound."""
    resource_type, resource_id, reference, reference_field = linked_reference
    try:
        async with semaphore:
            fetch_result = await monolith_override("_fetch_linked_resource_row", _fetch_linked_resource_row)(
                source_record,
                resource_type,
                resource_id,
                reference=reference,
                reference_field=reference_field,
                timeout=timeout,
                run_id=run_id,
            )
        if not fetch_result:
            return None
        model, resource_row = fetch_result
        return resource_type, model, resource_row
    except Exception:
        monolith_logger().debug(
            "Failed to fetch linked Provider Directory resource %s/%s",
            resource_type,
            resource_id,
            exc_info=True,
        )
        return None


@dataclass
class _LinkedResourceRowBuffer:
    """Buffer fetched linked rows and persist exact compatibility ownership."""

    existing_resource_keys: set[tuple[str, Any]]
    compatibility_source_id: str
    write_options: ProviderDirectoryResourceWriteOptions
    progress_callback: Callable[[str, int], Awaitable[None]] | None
    flush_threshold: int
    rows_by_model: dict[type, list[dict[str, Any]]] = field(default_factory=dict)
    counts_by_resource: dict[str, int] = field(default_factory=dict)
    pending_row_count: int = 0

    async def add(
        self,
        resource_type: str,
        model: type,
        resource_row: dict[str, Any],
    ) -> None:
        """Buffer one fetched row and flush at the configured threshold."""
        self.rows_by_model.setdefault(model, []).append(resource_row)
        self.pending_row_count += 1
        self.existing_resource_keys.add((resource_type, resource_row.get("resource_id")))
        if self.pending_row_count >= self.flush_threshold:
            await self.flush()

    async def flush(self) -> None:
        """Persist buffered linked resources and clear the pending batch."""
        if not self.rows_by_model:
            return
        pending_rows_by_model = self.rows_by_model.copy()
        self.rows_by_model.clear()
        self.pending_row_count = 0
        compat_rows_fn = monolith_attr("_rows_for_compatibility_source")
        upsert_rows_fn = monolith_attr("_upsert_resource_rows")
        for model, resource_rows in pending_rows_by_model.items():
            if not resource_rows:
                continue
            compatible_rows = compat_rows_fn(resource_rows, self.compatibility_source_id)
            imported = await upsert_rows_fn(model, compatible_rows, options=self.write_options)
            if not imported:
                continue
            resource_name = model.__name__.removeprefix("ProviderDirectory")
            self.counts_by_resource[resource_name] = self.counts_by_resource.get(resource_name, 0) + imported
            if self.progress_callback is not None:
                await self.progress_callback(resource_name, imported)


async def _consume_linked_resource_tasks(
    tasks: list[asyncio.Task[tuple[str, type, dict[str, Any]] | None]],
    row_buffer: _LinkedResourceRowBuffer,
    deadline_seconds: int,
) -> None:
    """Consume linked fetches until completion or the shared deadline."""
    clock = monolith_override("time", time)
    asyncio_mod = monolith_override("asyncio", asyncio)
    deadline_at = clock.monotonic() + deadline_seconds if deadline_seconds > 0 else None
    try:
        for future in asyncio_mod.as_completed(tasks):
            try:
                if deadline_at is None:
                    fetch_result = await future
                else:
                    fetch_result = await asyncio_mod.wait_for(future, timeout=max(0.0, deadline_at - clock.monotonic()))
            except TimeoutError:
                break
            if not fetch_result:
                continue
            resource_type, model, resource_row = fetch_result
            await row_buffer.add(resource_type, model, resource_row)
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio_mod.gather(*tasks, return_exceptions=True)


def _linked_resource_row_buffer(
    source_record: dict[str, Any],
    existing_resource_keys: set[tuple[str, Any]],
    run_id: str | None,
    runtime_options: LinkedResourceRuntimeOptions,
) -> _LinkedResourceRowBuffer:
    """Build the linked-row buffer with one shared write contract."""
    source_ids = list(runtime_options.source_ids) or [source_record["source_id"]]
    compatibility_source_id = monolith_attr("_compatibility_storage_source_id")(source_ids)
    return monolith_override("_LinkedResourceRowBuffer", _LinkedResourceRowBuffer)(
        existing_resource_keys=existing_resource_keys,
        compatibility_source_id=compatibility_source_id,
        write_options=ProviderDirectoryResourceWriteOptions(
            run_id=run_id,
            track_seen=runtime_options.track_seen,
            seen_table=runtime_options.seen_table,
            canonical_api_base=(source_record.get("canonical_api_base") or source_record.get("api_base")),
            source_ids=[compatibility_source_id],
            dataset_scope=monolith_attr("_endpoint_dataset_write_scope")(source_record, runtime_options.dataset_id),
        ),
        progress_callback=runtime_options.progress_callback,
        flush_threshold=max(
            int(runtime_options.flush_rows or monolith_attr("_linked_resource_flush_rows")()),
            1,
        ),
    )


async def _import_linked_resource_rows(
    source_record: dict[str, Any],
    rows_by_resource: dict[str, list[dict[str, Any]]],
    *,
    per_source_limit: int,
    concurrency: int = 5,
    timeout: int,
    run_id: str | None,
    runtime_options: LinkedResourceRuntimeOptions | None = None,
) -> dict[str, int]:
    """Import linked resource rows into the provider-directory snapshot."""
    effective_options = runtime_options if runtime_options is not None else LinkedResourceRuntimeOptions()
    if per_source_limit <= 0:
        return {}
    existing_resource_keys, linked_references = monolith_override(
        "_linked_resource_import_plan", _linked_resource_import_plan
    )(source_record, rows_by_resource, per_source_limit)
    row_buffer = monolith_override("_linked_resource_row_buffer", _linked_resource_row_buffer)(
        source_record, existing_resource_keys, run_id, effective_options
    )
    asyncio_mod = monolith_override("asyncio", asyncio)
    semaphore = asyncio_mod.Semaphore(
        monolith_override("source_selection", source_selection).linked_resource_concurrency(
            monolith_module(), source_record, concurrency
        )
    )
    fetch_reference = monolith_override("_fetch_linked_resource_reference", _fetch_linked_resource_reference)
    tasks = [
        asyncio_mod.create_task(
            fetch_reference(source_record, linked_reference, semaphore, timeout=timeout, run_id=run_id)
        )
        for linked_reference in linked_references
    ]
    await monolith_override("_consume_linked_resource_tasks", _consume_linked_resource_tasks)(
        tasks, row_buffer, effective_options.deadline_seconds
    )
    await row_buffer.flush()
    return row_buffer.counts_by_resource
