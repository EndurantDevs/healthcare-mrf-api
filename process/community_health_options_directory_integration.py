# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Import the qualified 2026 SHOP capture through the shared directory candidate writer."""

from contextlib import nullcontext
from functools import partial

from process import community_health_options_directory_capture as capture
from process import provider_directory_generic_source_policy as source_policy
from process import provider_directory_locator_integration as shared

SOURCE_ID = capture.SOURCE_ID
OWNER_ID = capture.OWNER_ID
ENTRY_ID = capture.ENTRY_ID
TRANSPORT = capture.TRANSPORT
ADAPTER_ID = capture.ADAPTER_ID
ENDPOINT_SCOPE = capture.ENDPOINT_SCOPE
ORG_NAME = capture.ORG_NAME
RESOURCE_TYPES = capture.RESOURCE_TYPES
REQUIRES_PROXY = False
RESOURCE_PROFILE = "A6"

is_explicit_selection = partial(shared.is_explicit_selection, capture)
source_row = partial(shared.source_row, capture)
is_source = partial(shared.is_source, capture)
require_task = partial(shared.require_task, capture)


def endpoint_contract():
    """Keep the historically scoped adapter fingerprint stable across retries."""
    return {
        "adapter": ADAPTER_ID,
        "transport": TRANSPORT,
        "resources": list(RESOURCE_TYPES),
        "coverage": capture.COVERAGE_MODE,
    }


async def import_group(directory, source_record, *, run_id, persist, progress_callback, cancel_check):
    """Only a complete reconciled SHOP capture may write directory candidate rows."""
    checkpoint = source_record.get("_pagination_checkpoint_context")
    capture.require(
        checkpoint is not None
        and checkpoint.acquisition_root_run_id
        and source_record.get("_endpoint_dataset_id") == checkpoint.dataset_id
        and source_record.get("_resource_hash_contract"),
        "prepared_candidate_required",
    )
    scope = directory.source_proxy.current_run()
    capture.require(
        scope is not None
        and not scope.enabled(source_record)
        and not scope.credentials.get(SOURCE_ID)
        and not directory._credential_spec_for_source(source_record),
        "direct_anonymous_transport_required",
    )
    await cancel_check()
    async with capture.acquire_directory(
        checkpoint.acquisition_root_run_id,
        progress=progress_callback,
        cancel_check=cancel_check,
        require_retained=bool(
            checkpoint.retry_of_run_id and not getattr(checkpoint, "allow_initial_nomi_capture", False)
        ),
    ) as (completed, proof):
        write_scope = (
            source_policy.source_transaction(directory.db)
            if source_policy.is_source_storage_required()
            else nullcontext()
        )
        async with write_scope:
            written = await shared._persist_capture(
                capture,
                directory,
                completed,
                source_record.get("_semantic_projection_as_of"),
                run_id,
                persist,
                cancel_check,
            )
            capture.require(written == proof["resource_counts"], "candidate_counts_changed")
            await cancel_check()
    return shared._capture_results(capture, written, proof)
