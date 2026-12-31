# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""ALOHR GraphQL paged streaming, checkpointing, and source-group import helpers."""

from __future__ import annotations

import asyncio
import json
import urllib.parse
import urllib.request
from typing import Any

from db.models import db
from process import provider_directory_source_proxy as source_proxy
from process.importers.provider_directory.acquisition.http_fetch import _post_json_sync
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.ingestion.checkpoints import (
    _clear_pagination_checkpoints,
    _load_or_initialize_pagination_checkpoint,
    _save_pagination_checkpoint,
)
from process.importers.provider_directory.options import AlohrAppendCallback as AlohrAppendCallback
from process.importers.provider_directory.options import AlohrGraphQLImportOptions as AlohrGraphQLImportOptions
from process.importers.provider_directory.options import AlohrGraphQLImportState as AlohrGraphQLImportState
from process.importers.provider_directory.options import AlohrGraphQLStreamSpec as AlohrGraphQLStreamSpec
from process.importers.provider_directory.options import AlohrGraphQLStreamState as AlohrGraphQLStreamState
from process.importers.provider_directory.options import (
    ProviderDirectoryResourceWriteOptions as ProviderDirectoryResourceWriteOptions,
)
from process.provider_directory_source_checkpoint_control import source_checkpoint_transaction

__all__ = (
    "_alohr_graphql_checkpoint_locator",
    "_alohr_graphql_checkpoint_token",
    "_alohr_graphql_stream_specs",
    "_alohr_resource_diagnostic",
    "_bounded_alohr_graphql_items",
    "_can_advance_alohr_graphql_stream_page",
    "_can_fetch_alohr_graphql_stream",
    "_fetch_alohr_graphql_page",
    "_fetch_alohr_graphql_stream",
    "_finalize_alohr_checkpoints",
    "_finalize_alohr_graphql_stats",
    "_finalize_alohr_stale_rows",
    "_import_alohr_graphql_source_group",
    "_initialize_alohr_graphql_import_state",
    "_load_alohr_graphql_stream_state",
    "_merge_alohr_resource_diagnostic",
    "_record_alohr_graphql_stream",
    "_save_alohr_graphql_stream_page",
    "_write_alohr_graphql_page",
)


async def _fetch_alohr_graphql_page(
    query: str,
    root_key: str,
    item_key: str,
    *,
    next_token: str | None,
    timeout: int,
) -> tuple[list[dict[str, Any]], str | None, str | None]:
    request_by_field = {
        "query": query,
        "variables": {"criteria": {}, "nextToken": next_token},
    }
    status_code, response_payload, error, _elapsed = await monolith_override("asyncio", asyncio).to_thread(
        monolith_override("_post_json_sync", _post_json_sync),
        monolith_attr("ALOHR_GRAPHQL_URL"),
        request_by_field,
        timeout=timeout,
        extra_headers={"tenantId": monolith_attr("ALOHR_TENANT_ID")},
    )
    if error:
        return [], None, error
    if status_code != 200:
        return [], None, f"http_{status_code}"
    if not isinstance(response_payload, dict):
        return [], None, "invalid_json"
    errors = response_payload.get("errors")
    if errors:
        return [], None, f"graphql_errors:{json.dumps(errors, default=str)[:500]}"
    result_by_field = (
        response_payload.get("data", {}).get(root_key) if isinstance(response_payload.get("data"), dict) else None
    )
    if not isinstance(result_by_field, dict):
        return [], None, f"missing_graphql_result:{root_key}"
    source_items = [source_item for source_item in result_by_field.get(item_key) or [] if isinstance(source_item, dict)]
    return source_items, monolith_attr("_clean_text")(result_by_field.get("nextToken")), None


def _alohr_graphql_checkpoint_locator(root_key: str, next_token: str | None) -> str:
    query_items = [("stream", root_key)]
    if next_token:
        query_items.append(("nextToken", next_token))
    urllib_mod = monolith_override("urllib", urllib)
    return f"{monolith_attr('ALOHR_GRAPHQL_URL')}?{urllib_mod.parse.urlencode(query_items)}"


def _alohr_graphql_checkpoint_token(locator: str, root_key: str) -> str | None:
    urllib_mod = monolith_override("urllib", urllib)
    parsed = urllib_mod.parse.urlsplit(locator)
    expected = urllib_mod.parse.urlsplit(monolith_attr("ALOHR_GRAPHQL_URL"))
    query_items = urllib_mod.parse.parse_qs(parsed.query, keep_blank_values=True)
    if (
        parsed.scheme.lower() != expected.scheme.lower()
        or parsed.netloc.lower() != expected.netloc.lower()
        or parsed.path.rstrip("/") != expected.path.rstrip("/")
        or parsed.fragment
        or query_items.get("stream") != [root_key]
        or set(query_items) - {"stream", "nextToken"}
        or len(query_items.get("nextToken", [])) > 1
    ):
        raise ValueError("invalid ALOHR GraphQL pagination checkpoint")
    return monolith_attr("_clean_text")((query_items.get("nextToken") or [None])[0])


def _alohr_resource_diagnostic(
    *,
    complete: bool,
    error: str | None,
    pages_fetched: int,
    rows_fetched: int,
    rows_written: int,
    row_limit_reached: bool,
    page_limit_reached: bool,
    next_url_remaining: bool = False,
) -> dict[str, Any]:
    return {
        "complete": complete,
        "bounded": row_limit_reached or page_limit_reached,
        "error": error,
        "pages_fetched": pages_fetched,
        "rows_fetched": rows_fetched,
        "rows_written": rows_written,
        "row_limit_reached": row_limit_reached,
        "page_limit_reached": page_limit_reached,
        "hard_page_limit_reached": False,
        "next_url_remaining": next_url_remaining,
    }


def _merge_alohr_resource_diagnostic(
    existing: dict[str, Any] | None,
    current: dict[str, Any],
) -> dict[str, Any]:
    if not existing:
        return current
    errors = [error for error in (existing.get("error"), current.get("error")) if error]
    return {
        "complete": existing.get("complete") is True and current.get("complete") is True,
        "bounded": bool(existing.get("bounded") or current.get("bounded")),
        "error": "; ".join(dict.fromkeys(errors)) or None,
        "pages_fetched": int(existing.get("pages_fetched") or 0) + int(current.get("pages_fetched") or 0),
        "rows_fetched": int(existing.get("rows_fetched") or 0) + int(current.get("rows_fetched") or 0),
        "rows_written": int(existing.get("rows_written") or 0) + int(current.get("rows_written") or 0),
        "row_limit_reached": bool(existing.get("row_limit_reached") or current.get("row_limit_reached")),
        "page_limit_reached": bool(existing.get("page_limit_reached") or current.get("page_limit_reached")),
        "hard_page_limit_reached": False,
        "next_url_remaining": bool(existing.get("next_url_remaining") or current.get("next_url_remaining")),
    }


def _initialize_alohr_graphql_import_state(
    source_group: list[dict[str, Any]],
    resource_types: list[str],
    options: AlohrGraphQLImportOptions,
) -> AlohrGraphQLImportState:
    source_ids = sorted(source_record["source_id"] for source_record in source_group)
    compatibility_source = monolith_attr("_compatibility_storage_source")(source_group)
    canonical_api_base = compatibility_source.get("canonical_api_base") or compatibility_source.get("api_base")
    return monolith_override("AlohrGraphQLImportState", AlohrGraphQLImportState)(
        source_ids=source_ids,
        compatibility_source_id=compatibility_source["source_id"],
        selected_resource_types=set(resource_types),
        canonical_api_base=canonical_api_base,
        options=options,
        source_counts_by_resource={resource_type: 0 for resource_type in resource_types},
    )


async def _load_alohr_graphql_stream_state(
    stream_spec: AlohrGraphQLStreamSpec,
    options: AlohrGraphQLImportOptions,
) -> AlohrGraphQLStreamState:
    start_locator = monolith_override("_alohr_graphql_checkpoint_locator", _alohr_graphql_checkpoint_locator)(
        stream_spec.root_key, None
    )
    resume_state = None
    if options.checkpoint_context:
        resume_state = await monolith_override(
            "_load_or_initialize_pagination_checkpoint", _load_or_initialize_pagination_checkpoint
        )(
            options.checkpoint_context,
            stream_spec.checkpoint_resource_type,
            start_locator,
        )
    current_locator = start_locator
    if resume_state:
        current_locator = None if resume_state.complete else resume_state.next_url
    recent_locator_hashes = list(resume_state.recent_url_hashes if resume_state else ())
    return monolith_override("AlohrGraphQLStreamState", AlohrGraphQLStreamState)(
        current_locator=current_locator,
        pages_fetched=resume_state.pages_processed if resume_state else 0,
        rows_fetched=resume_state.rows_processed if resume_state else 0,
        recent_locator_hashes=recent_locator_hashes,
        visited_locator_hashes=set(recent_locator_hashes),
    )


def _can_fetch_alohr_graphql_stream(
    stream_state: AlohrGraphQLStreamState,
    options: AlohrGraphQLImportOptions,
) -> bool:
    if options.page_limit > 0 and stream_state.pages_fetched >= options.page_limit:
        stream_state.is_page_limit_reached = True
        return False
    if options.per_resource_limit > 0 and stream_state.rows_fetched >= options.per_resource_limit:
        stream_state.is_row_limit_reached = True
        return False
    return True


def _bounded_alohr_graphql_items(
    source_items: list[dict[str, Any]],
    proposed_next_token: str | None,
    stream_state: AlohrGraphQLStreamState,
    options: AlohrGraphQLImportOptions,
) -> list[dict[str, Any]]:
    if options.per_resource_limit <= 0:
        return source_items
    remaining_count = max(0, options.per_resource_limit - stream_state.rows_fetched)
    accepted_source_items = source_items[:remaining_count]
    stream_state.is_row_limit_reached = len(accepted_source_items) < len(source_items) or bool(
        proposed_next_token and len(accepted_source_items) >= remaining_count
    )
    return accepted_source_items


async def _write_alohr_graphql_page(
    import_state: AlohrGraphQLImportState,
    source_items: list[dict[str, Any]],
    append_item: AlohrAppendCallback,
) -> dict[str, int]:
    resource_rows_by_model: dict[type, list[dict[str, Any]]] = {}
    for source_item in source_items:
        append_item(
            resource_rows_by_model,
            import_state.compatibility_source_id,
            source_item,
        )
    written_counts_by_resource: dict[str, int] = {}
    for model, model_rows in resource_rows_by_model.items():
        resource_type = monolith_attr("RESOURCE_TYPES_BY_MODEL").get(model)
        if resource_type not in import_state.selected_resource_types:
            continue
        written_count = await monolith_attr("_upsert_resource_rows")(
            model,
            model_rows,
            options=monolith_override("ProviderDirectoryResourceWriteOptions", ProviderDirectoryResourceWriteOptions)(
                run_id=import_state.options.run_id,
                track_seen=import_state.options.stale_cleanup,
                seen_table=import_state.options.seen_table,
                canonical_api_base=import_state.canonical_api_base,
                source_ids=[import_state.compatibility_source_id],
                dataset_scope=monolith_attr("_endpoint_dataset_write_scope")(
                    {
                        "_resource_hash_contract": (import_state.options.resource_hash_contract),
                        "_semantic_projection_as_of": (import_state.options.semantic_projection_as_of),
                    },
                    import_state.options.dataset_id,
                ),
            ),
        )
        prior_count = import_state.source_counts_by_resource.get(resource_type, 0)
        import_state.source_counts_by_resource[resource_type] = prior_count + written_count
        written_counts_by_resource[resource_type] = written_count
    return written_counts_by_resource


async def _save_alohr_graphql_stream_page(
    stream_spec: AlohrGraphQLStreamSpec,
    stream_state: AlohrGraphQLStreamState,
    options: AlohrGraphQLImportOptions,
    request_locator_hash: str,
    next_locator: str | None,
) -> None:
    if options.checkpoint_context:
        stream_state.recent_locator_hashes.append(request_locator_hash)
        del stream_state.recent_locator_hashes[: -monolith_attr("PAGINATION_CHECKPOINT_RECENT_URL_LIMIT")]
        await monolith_override("_save_pagination_checkpoint", _save_pagination_checkpoint)(
            options.checkpoint_context,
            stream_spec.checkpoint_resource_type,
            next_url=next_locator,
            pages_processed=stream_state.pages_fetched,
            rows_processed=stream_state.rows_fetched,
            recent_url_hashes=stream_state.recent_locator_hashes,
        )
    stream_state.visited_locator_hashes.add(request_locator_hash)
    stream_state.current_locator = next_locator


def _record_alohr_graphql_stream(
    import_state: AlohrGraphQLImportState,
    stream_spec: AlohrGraphQLStreamSpec,
    stream_state: AlohrGraphQLStreamState,
) -> None:
    is_complete = (
        stream_state.error is None
        and not stream_state.is_row_limit_reached
        and not stream_state.is_page_limit_reached
        and not stream_state.current_locator
    )
    stream_diagnostic = monolith_override("_alohr_resource_diagnostic", _alohr_resource_diagnostic)(
        complete=is_complete,
        error=stream_state.error,
        pages_fetched=stream_state.pages_fetched,
        rows_fetched=stream_state.rows_fetched,
        rows_written=sum(stream_state.written_counts_by_resource.values()),
        row_limit_reached=stream_state.is_row_limit_reached,
        page_limit_reached=stream_state.is_page_limit_reached,
        next_url_remaining=bool(stream_state.current_locator),
    )
    import_state.checkpoint_diagnostics_by_resource[stream_spec.checkpoint_resource_type] = stream_diagnostic
    for resource_type in stream_spec.resource_types:
        if resource_type not in import_state.selected_resource_types:
            continue
        resource_diagnostic_by_field = dict(stream_diagnostic)
        resource_diagnostic_by_field["rows_written"] = stream_state.written_counts_by_resource.get(resource_type, 0)
        import_state.diagnostics_by_resource[resource_type] = monolith_override(
            "_merge_alohr_resource_diagnostic", _merge_alohr_resource_diagnostic
        )(
            import_state.diagnostics_by_resource.get(resource_type),
            resource_diagnostic_by_field,
        )


async def _can_advance_alohr_graphql_stream_page(
    import_state: AlohrGraphQLImportState,
    stream_spec: AlohrGraphQLStreamSpec,
    stream_state: AlohrGraphQLStreamState,
) -> bool:
    try:
        next_token = monolith_override("_alohr_graphql_checkpoint_token", _alohr_graphql_checkpoint_token)(
            stream_state.current_locator or "", stream_spec.root_key
        )
    except ValueError as exc:
        stream_state.error = str(exc)
        return False
    request_locator_hash = monolith_attr("_pagination_url_hash")(stream_state.current_locator or "")
    if request_locator_hash in stream_state.visited_locator_hashes:
        stream_state.error = "pagination_cursor_repeated"
        return False
    fetch_page = monolith_override("_fetch_alohr_graphql_page", _fetch_alohr_graphql_page)
    source_items, proposed_next_token, stream_state.error = await fetch_page(
        stream_spec.query,
        stream_spec.root_key,
        stream_spec.item_key,
        next_token=next_token,
        timeout=import_state.options.timeout,
    )
    if stream_state.error:
        return False
    accepted_source_items = monolith_override("_bounded_alohr_graphql_items", _bounded_alohr_graphql_items)(
        source_items, proposed_next_token, stream_state, import_state.options
    )
    checkpoint_tx = monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)
    async with checkpoint_tx(monolith_override("db", db), schema=monolith_attr("_schema")()):
        written_counts_by_resource = await monolith_override("_write_alohr_graphql_page", _write_alohr_graphql_page)(
            import_state, accepted_source_items, stream_spec.append_item
        )
        stream_state.pages_fetched += 1
        stream_state.rows_fetched += len(accepted_source_items)
        for resource_type, written_count in written_counts_by_resource.items():
            stream_state.written_counts_by_resource[resource_type] = (
                stream_state.written_counts_by_resource.get(resource_type, 0) + written_count
            )
        locator_fn = monolith_override("_alohr_graphql_checkpoint_locator", _alohr_graphql_checkpoint_locator)
        next_locator = locator_fn(stream_spec.root_key, proposed_next_token) if proposed_next_token else None
        await monolith_override("_save_alohr_graphql_stream_page", _save_alohr_graphql_stream_page)(
            stream_spec, stream_state, import_state.options, request_locator_hash, next_locator
        )
    return not stream_state.is_row_limit_reached


async def _fetch_alohr_graphql_stream(
    import_state: AlohrGraphQLImportState,
    stream_spec: AlohrGraphQLStreamSpec,
) -> None:
    if not (import_state.selected_resource_types & set(stream_spec.resource_types)):
        return
    stream_state = await monolith_override("_load_alohr_graphql_stream_state", _load_alohr_graphql_stream_state)(
        stream_spec,
        import_state.options,
    )
    while stream_state.current_locator and monolith_override(
        "_can_fetch_alohr_graphql_stream", _can_fetch_alohr_graphql_stream
    )(
        stream_state,
        import_state.options,
    ):
        if not await monolith_override(
            "_can_advance_alohr_graphql_stream_page", _can_advance_alohr_graphql_stream_page
        )(
            import_state,
            stream_spec,
            stream_state,
        ):
            break
    monolith_override("_record_alohr_graphql_stream", _record_alohr_graphql_stream)(
        import_state, stream_spec, stream_state
    )


def _finalize_alohr_graphql_stats(import_state: AlohrGraphQLImportState) -> None:
    for resource_type, diagnostic in import_state.diagnostics_by_resource.items():
        diagnostic["rows_written"] = import_state.source_counts_by_resource.get(resource_type, 0)
        import_state.stats_by_resource[resource_type] = {
            "sources_attempted": 1,
            "sources_completed": 1 if diagnostic.get("complete") else 0,
            "sources_bounded": 1 if diagnostic.get("bounded") else 0,
            "sources_failed": 1 if diagnostic.get("error") else 0,
            "sources_empty": 1 if diagnostic.get("complete") and not diagnostic.get("rows_fetched") else 0,
            "pages_fetched": int(diagnostic.get("pages_fetched") or 0),
            "rows_fetched": int(diagnostic.get("rows_fetched") or 0),
        }


async def _finalize_alohr_stale_rows(import_state: AlohrGraphQLImportState) -> None:
    if not import_state.options.stale_cleanup:
        return
    for resource_type, diagnostic in import_state.diagnostics_by_resource.items():
        if not diagnostic.get("complete"):
            continue
        if import_state.options.seen_table:
            import_state.stale_ready_source_ids_by_resource[resource_type] = [import_state.compatibility_source_id]
            continue
        model = monolith_attr("RESOURCE_MODELS_BY_TYPE").get(resource_type)
        if model is None:
            continue
        deleted_count = await monolith_attr("_delete_stale_resource_rows")(
            model,
            import_state.compatibility_source_id,
            import_state.options.run_id,
            use_seen_table=True,
        )
        if deleted_count:
            prior_count = import_state.stale_counts_by_resource.get(resource_type, 0)
            import_state.stale_counts_by_resource[resource_type] = prior_count + deleted_count


async def _finalize_alohr_checkpoints(import_state: AlohrGraphQLImportState) -> None:
    context = import_state.options.checkpoint_context
    diagnostics_by_resource = import_state.checkpoint_diagnostics_by_resource
    if not context or not diagnostics_by_resource:
        return
    incomplete_resource_types = [
        resource_type
        for resource_type, diagnostic in diagnostics_by_resource.items()
        if diagnostic.get("complete") is not True or diagnostic.get("error") or diagnostic.get("bounded")
    ]
    if incomplete_resource_types:
        if import_state.options.resume_required_entries is not None:
            import_state.options.resume_required_entries.update(
                f"{source_id}:{resource_type}"
                for source_id in import_state.source_ids
                for resource_type in incomplete_resource_types
            )
        return
    await monolith_override("_clear_pagination_checkpoints", _clear_pagination_checkpoints)(
        context, list(diagnostics_by_resource)
    )


def _alohr_graphql_stream_specs(
    options: AlohrGraphQLImportOptions,
) -> tuple[AlohrGraphQLStreamSpec, ...]:
    def append_provider(
        resource_rows_by_model: dict[type, list[dict[str, Any]]],
        source_id: str,
        source_item: dict[str, Any],
    ) -> None:
        """Append one normalized provider from the GraphQL response."""
        monolith_attr("_append_alohr_provider_rows")(
            resource_rows_by_model,
            source_id,
            source_item,
            run_id=options.run_id,
            semantic_projection_as_of=options.semantic_projection_as_of,
        )

    def append_organization(
        resource_rows_by_model: dict[type, list[dict[str, Any]]],
        source_id: str,
        source_item: dict[str, Any],
    ) -> None:
        """Append one normalized organization from the GraphQL response."""
        monolith_attr("_append_alohr_organization_rows")(
            resource_rows_by_model,
            source_id,
            source_item,
            run_id=options.run_id,
            semantic_projection_as_of=options.semantic_projection_as_of,
        )

    return (
        monolith_override("AlohrGraphQLStreamSpec", AlohrGraphQLStreamSpec)(
            monolith_attr("ALOHR_PROVIDER_QUERY"),
            monolith_attr("ALOHR_PROVIDER_GRAPHQL_ROOT"),
            monolith_attr("ALOHR_PROVIDER_GRAPHQL_ITEM_ROOT"),
            append_provider,
            ("Practitioner", "Location", "PractitionerRole"),
            monolith_attr("ALOHR_PROVIDER_CHECKPOINT_RESOURCE"),
        ),
        monolith_override("AlohrGraphQLStreamSpec", AlohrGraphQLStreamSpec)(
            monolith_attr("ALOHR_ORGANIZATION_QUERY"),
            monolith_attr("ALOHR_ORGANIZATION_GRAPHQL_ROOT"),
            monolith_attr("ALOHR_ORGANIZATION_GRAPHQL_ITEM_ROOT"),
            append_organization,
            ("Organization", "Location"),
            monolith_attr("ALOHR_ORGANIZATION_CHECKPOINT_RESOURCE"),
        ),
    )


async def _import_alohr_graphql_source_group(
    source_group: list[dict[str, Any]],
    resource_types: list[str],
    options: AlohrGraphQLImportOptions,
) -> tuple[
    list[str],
    dict[str, dict[str, Any]],
    dict[str, int],
    dict[str, int],
    dict[str, dict[str, Any]],
    dict[str, int],
    dict[str, list[str]],
]:
    """Import alohr graphql source group into the provider-directory snapshot."""
    for source_record in source_group:
        monolith_override("source_proxy", source_proxy).require_direct_transport(monolith_module(), source_record)
    import_state = monolith_override("_initialize_alohr_graphql_import_state", _initialize_alohr_graphql_import_state)(
        source_group,
        resource_types,
        options,
    )
    stream_specs = monolith_override("_alohr_graphql_stream_specs", _alohr_graphql_stream_specs)(options)
    for stream_spec in stream_specs:
        await monolith_override("_fetch_alohr_graphql_stream", _fetch_alohr_graphql_stream)(import_state, stream_spec)
    monolith_override("_finalize_alohr_graphql_stats", _finalize_alohr_graphql_stats)(import_state)
    await monolith_override("_finalize_alohr_stale_rows", _finalize_alohr_stale_rows)(import_state)
    await monolith_override("_finalize_alohr_checkpoints", _finalize_alohr_checkpoints)(import_state)
    return (
        import_state.source_ids,
        import_state.diagnostics_by_resource,
        import_state.source_counts_by_resource,
        {},
        import_state.stats_by_resource,
        import_state.stale_counts_by_resource,
        import_state.stale_ready_source_ids_by_resource,
    )
