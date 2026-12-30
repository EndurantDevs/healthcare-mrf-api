# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Highmark's partitioned Provider Directory REST contract."""

import re
from dataclasses import replace

API_ROOT = "https://apicms.hmhs.com/fhir/v4/providers"
KEY_HEADER = "x-hmhs-keyId"
PAGE_SIZE = 500
WINDOW_CEILING = 4000
WINDOW_MAX_PAGES = 12
EXPIRED_CONTINUATION_ERROR = "highmark_expired_continuation"
EXPIRED_CONTINUATION_RETRY_DELAY_SECONDS = 15
RETIRED_CURSOR_KEY = "highmark_retired_companion_cursor_v1"
CHUNKED_PARTITIONS = frozenset({"HM", "HMDE", "HMNY", "HMWV"})
CHUNKED_API_BASES = frozenset(f"{API_ROOT}/{partition}" for partition in CHUNKED_PARTITIONS)
COMPANION_RESOURCES = frozenset(
    {
        "HealthcareService",
        "InsurancePlan",
        "Location",
        "Organization",
        "OrganizationAffiliation",
        "Practitioner",
    }
)
CHUNKED_RESOURCES = frozenset({"PractitionerRole", *COMPANION_RESOURCES})
RETAINED_COMPANIONS = {base: COMPANION_RESOURCES for base in CHUNKED_API_BASES}
ROLE_REQUEST_TIMEOUT_SECONDS = 60
SOURCE_URL = (
    "https://cmsapiportal.hmhs.com/api-details?Itemid=171"
    "&apiId=696bf543-f205-428f-8065-b3ca967935c7&catalogModuleId=119"
    "&managerId=1&swaggerVersion=2.0&type=rest&usage=api"
)
PARTITIONS = {
    "HM": "Highmark Pennsylvania Non-Medicaid",
    "HMPAMS": "Highmark Pennsylvania Medicaid",
    "HMWVMS": "Highmark West Virginia Medicaid",
    "HMDE": "Highmark Delaware",
    "HMWV": "Highmark West Virginia",
    "HMNY": "Highmark New York",
    "BCBSDE": "Blue Cross Blue Shield Delaware",
    "BCBSWY": "Blue Cross Blue Shield of Wyoming",
}
API_BASES = frozenset(f"{API_ROOT}/{partition}" for partition in PARTITIONS)


SPLITTABLE_WINDOW_ERRORS = frozenset({"http_408", "http_500", "http_502", "http_503", "http_504"})
PASS_TWO_SPLIT_LIMIT = 64


def retry_fallback_seconds(fetch_error, default_seconds):
    """Use a short backoff when retrying an evicted Highmark continuation cursor."""
    return EXPIRED_CONTINUATION_RETRY_DELAY_SECONDS if fetch_error == EXPIRED_CONTINUATION_ERROR else default_seconds


def _is_splittable_window_failure(fetched):
    if not (
        fetched.transient
        and not fetched.deadline_reached
        and fetched.pages_fetched >= 1
        and isinstance(fetched.error, str)
    ):
        return False
    if fetched.error in SPLITTABLE_WINDOW_ERRORS:
        return True
    normalized_error = fetched.error.lower()
    return "deadline" not in normalized_error and ("timeout" in normalized_error or "timed out" in normalized_error)


def _is_chunked_source(directory, source_record):
    api_base = directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    return api_base in CHUNKED_API_BASES


def _uncommitted_window(directory, base, resource, config, plan, census):
    """Find the counted leaf whose first pass failed without committing evidence."""
    failure = plan.failure
    if (
        base not in CHUNKED_API_BASES
        or resource not in CHUNKED_RESOURCES
        or config.census_mode != directory.leaf_census.CONTRACT
        or failure is None
        or not isinstance(failure.message, str)
        or not isinstance(failure.window_id, str)
        or census.failure is not None
        or not census.leaf_sum
        or census.leaf_sum["count_pre"] is None
        or census.leaf_sum["count_post"] is not None
        or any(
            window.passes and window.state is not directory.time_partition.WindowState.READY
            for window in plan.windows.values()
        )
    ):
        return None
    window = plan.windows.get(failure.window_id)
    root = plan.windows["root"]
    if (
        not window
        or window.passes
        or window.state is not directory.time_partition.WindowState.READY
        or any(f"{window.window_id}.{index}" in plan.windows for index in (0, 1))
        or window.count is None
        or window.count < 1
        or root.start != config.start
        or (config.end is not None and root.end != config.end)
    ):
        return None
    return window


def recover_first_pass(directory, base, resource, config, plan, census, rows_processed, *, retry_incomplete=False):
    """Preserve counted windows and committed passes when recovering a failed first pass."""
    window = _uncommitted_window(directory, base, resource, config, plan, census)
    if window is None or type(rows_processed) is not int:
        return None
    failure = plan.failure
    # Failed passes were included in the fetched row counter but never wrote proof.
    committed_rows = sum((leaf.count or 0) * len(leaf.passes) for leaf in plan.leaf_windows())
    if retry_incomplete and failure.code == "incomplete_window":
        partial = rows_processed - committed_rows
        if (
            failure.message != "window acquisition was incomplete"
            or plan.pending_count_windows()
            or not 0 <= partial < window.count
            or partial % config.page_count
        ):
            return None
        directory.leaf_census.validate(census, plan)
        # Reissue the original window on a direct retry. Never accept its partial rows as proof.
        plan.failure = None
        return committed_rows
    if (
        failure.code != "duplicate_resource_id"
        or window.count < 2
        or not re.fullmatch(r"duplicate resource id '[A-Za-z0-9.-]{1,64}'", failure.message)
        or rows_processed != committed_rows + window.count
    ):
        return None
    directory.leaf_census.validate(census, plan)
    # Share the windows so the acquisition loop observes the split. Keep the
    # terminal failure on the original plan until the split has succeeded.
    if replace(plan, failure=None).split_acquisition_window(window.window_id) is None:
        return None
    plan.failure = None
    return committed_rows


async def split_duplicate_pass(directory, request):
    """Checkpoint the exact parent before the normal child counts and twin passes."""
    state = request.state
    source = request.source_record
    base = directory._canonical_base(source.get("canonical_api_base") or source.get("api_base"))
    if (
        request.pass_number != 1
        or base not in CHUNKED_API_BASES
        or source.get("source_id") != companion_source_id(directory, base)
        or len(request.window_fetch.resources) != request.window.count
    ):
        return None
    committed_rows = recover_first_pass(
        directory, base, request.resource_type, request.config, state.plan, state.census, state.rows_fetched
    )
    if committed_rows is None:
        return None
    state.rows_fetched = committed_rows
    await directory.capped_partition._save(directory, request.resource_type, request.config, state)
    return request.window


async def split_timed_out_window(directory, source_record, resource_type, config, state, window, fetched):
    """Keep exact leaf-sum counts while subdividing timed-out or 5xx Highmark windows."""
    if not (
        _is_chunked_source(directory, source_record)
        and _is_splittable_window_failure(fetched)
        and state.plan.split_acquisition_window(window.window_id)
    ):
        return None
    state.pages_fetched += fetched.pages_fetched
    await directory._save_last_updated_partition_plan(
        state.context,
        resource_type,
        config,
        state.plan,
        census=state.census,
        pages_processed=state.pages_fetched,
        rows_processed=state.rows_fetched,
    )
    return window


async def _count_subwindow(directory, source_record, config, state, options, subwindow, pages):
    if options.cancel_ctx is not None:
        await directory._raise_if_resource_import_cancelled(options.cancel_ctx, options.cancel_task)
    if state.deadline_at is not None and directory._last_updated_partition_monotonic() >= state.deadline_at:
        return (
            None,
            pages,
            directory.LastUpdatedWindowFetch(
                (), pages, False, bounded=True, error="deadline_reached", deadline_reached=True
            ),
        )
    count_url = directory._last_updated_partition_count_url(state, config, subwindow)
    count_fetch = await directory._fetch_last_updated_partition_count(
        source_record, count_url, timeout=options.timeout, deadline_at=state.deadline_at
    )
    pages += count_fetch.pages_fetched
    if count_fetch.transient:
        is_deadline = bool(count_fetch.error and "deadline" in count_fetch.error.lower())
        return (
            None,
            pages,
            directory.LastUpdatedWindowFetch(
                (),
                pages,
                False,
                bounded=is_deadline,
                error=count_fetch.error or "window_pass_two_count_transient",
                transient=True,
                retry_not_before=count_fetch.retry_not_before,
                deadline_reached=is_deadline,
            ),
        )
    if (
        count_fetch.observation is None
        or count_fetch.observation.kind is not directory.CountKind.EXACT
        or count_fetch.observation.count is None
    ):
        return (
            None,
            pages,
            directory.LastUpdatedWindowFetch((), pages, False, error="window_pass_two_split_count_unknown"),
        )
    subwindow.count = count_fetch.observation.count
    return subwindow, pages, None


async def _split_counted_subwindow(directory, source_record, config, state, options, parent, pages):
    midpoint = state.plan._split_midpoint(parent)
    left = directory.TimeWindow(f"{parent.window_id}.0", parent.start, midpoint)
    right = directory.TimeWindow(f"{parent.window_id}.1", midpoint, parent.end)
    left, pages, failure = await _count_subwindow(directory, source_record, config, state, options, left, pages)
    if failure is not None:
        return (), pages, failure
    right, pages, failure = await _count_subwindow(directory, source_record, config, state, options, right, pages)
    if failure is not None:
        return (), pages, failure
    if left.count + right.count != parent.count:
        return (
            (),
            pages,
            directory.LastUpdatedWindowFetch((), pages, False, error="window_pass_two_split_count_mismatch"),
        )
    return tuple(child for child in (right, left) if child.count > 0), pages, None


async def verify_timed_out_pass_two_window(
    directory, source_record, resource_type, config, state, options, window, fetched
):
    """Verify a Pass-1-committed Highmark window by bisecting Pass 2 across exact sub-intervals."""
    if not (
        _is_chunked_source(directory, source_record)
        and _is_splittable_window_failure(fetched)
        and set(window.passes) == {1}
        and window.count is not None
        and window.count > 0
    ):
        return fetched
    min_width = state.plan.config.minimum_width
    if window.end - window.start < 2 * min_width:
        return fetched
    pages = fetched.pages_fetched
    children, pages, failure = await _split_counted_subwindow(
        directory, source_record, config, state, options, window, pages
    )
    if failure is not None:
        return failure
    pending_subwindows = list(children)
    collected_resources = []
    splits_used = 1
    while pending_subwindows:
        subwindow = pending_subwindows.pop()
        sub_url = directory._last_updated_partition_url(
            state.start_url, subwindow, page_count=config.page_count, count_only=False
        )
        sub_fetch = await directory._fetch_last_updated_partition_window(
            source_record,
            resource_type,
            sub_url,
            subwindow,
            timeout=options.timeout,
            cancel_ctx=options.cancel_ctx,
            cancel_task=options.cancel_task,
            deadline_at=state.deadline_at,
        )
        pages += sub_fetch.pages_fetched
        if sub_fetch.complete and not sub_fetch.bounded:
            collected_resources.extend(sub_fetch.resources)
            continue
        if (
            _is_splittable_window_failure(sub_fetch)
            and subwindow.end - subwindow.start >= 2 * min_width
            and splits_used < PASS_TWO_SPLIT_LIMIT
        ):
            splits_used += 1
            sub_children, pages, failure = await _split_counted_subwindow(
                directory, source_record, config, state, options, subwindow, pages
            )
            if failure is not None:
                return failure
            pending_subwindows.extend(sub_children)
            continue
        return replace(sub_fetch, resources=(), pages_fetched=pages)
    return directory.LastUpdatedWindowFetch(tuple(collected_resources), pages, True)


def chunked_resource_timeouts():
    """Apply the chunked request timeout to every date-partitioned Highmark resource."""
    return {
        (base, resource): ROLE_REQUEST_TIMEOUT_SECONDS for base in CHUNKED_API_BASES for resource in CHUNKED_RESOURCES
    }


def has_exact_census_key(directory, source_record, resource, api_base):
    """Authorize the census only with a header key bound to this exact tenant."""
    if (
        not (
            (resource == "PractitionerRole" and api_base in CHUNKED_API_BASES)
            or resource in RETAINED_COMPANIONS.get(api_base, ())
        )
        or source_record.get("auth_type") != "api_key"
        or source_record.get("requires_api_key") is not True
        or directory.source_proxy.selected_run(directory, source_record) is not None
    ):
        return False
    credential_spec = directory._credential_spec_for_source(source_record)
    api_key = credential_spec.get("api_key")
    return (
        set(credential_spec) == {"api_key", "_matched_by"}
        and credential_spec["_matched_by"] == [f"api_bases:{api_base}"]
        and isinstance(api_key, dict)
        and set(api_key) == {"header", "value"}
        and isinstance(api_key["header"], str)
        and api_key["header"].lower() == KEY_HEADER.lower()
        and isinstance(api_key["value"], str)
        and directory._api_key_header(credential_spec) is not None
    )


def _date_partition_settings(*, ceiling, maximum_pages_per_window):
    return {
        "start": "1900-01-01T00:00:00Z",
        "end": "resolved_now",
        "ceiling": ceiling,
        "minimum_width_seconds": 0.001,
        "boundary_precision_seconds": 0.001,
        "page_count": PAGE_SIZE,
        "maximum_pages_per_window": maximum_pages_per_window,
        "census_mode": "unfiltered-leaf-sum-v1",
    }


def _role_partition_acquisition(partition):
    if partition not in CHUNKED_PARTITIONS:
        return {}
    resources_by_name = {
        resource: _date_partition_settings(ceiling=WINDOW_CEILING, maximum_pages_per_window=WINDOW_MAX_PAGES)
        for resource in sorted(CHUNKED_RESOURCES)
    }
    return {
        "provider_directory_last_updated_partition_acquisition": {
            "enabled": True,
            "resources": resources_by_name,
        },
    }


def companion_source_id(directory, api_base):
    """Derive the exact enrolled source for a recoverable tenant."""
    if api_base not in RETAINED_COMPANIONS:
        return None
    return next(directory._stable_source_id(row) for row in seed_rows(()) if row["api_base"] == api_base)


def is_companion_source(directory, source_ids):
    """Identify a single source in the recovery allowlist."""
    return len(source_ids) == 1 and any(
        source_ids[0] == companion_source_id(directory, api_base) for api_base in RETAINED_COMPANIONS
    )


def companion_partition_settings(api_base, resource):
    """Use the counted acquisition for a separately admitted companion."""
    if resource not in RETAINED_COMPANIONS.get(api_base, ()):
        return None
    return _date_partition_settings(ceiling=WINDOW_CEILING, maximum_pages_per_window=WINDOW_MAX_PAGES)


def retained_companion_cursor(directory, checkpoint):
    """Recognize only a retired, previously resumable ordinary checkpoint."""
    from process.provider_directory_generic_source_storage import _is_resumable_transition_checkpoint

    archive_by_field = dict(directory._json_object(checkpoint.get("completeness_json")))
    original_by_field = {
        **checkpoint,
        "state": "active",
        "next_url": archive_by_field.pop(RETIRED_CURSOR_KEY, None),
        "completeness_json": archive_by_field,
    }
    pages, rows = checkpoint["pages_processed"], checkpoint["rows_processed"]
    if (
        checkpoint.get("state") != "superseded"
        or checkpoint.get("next_url") is not None
        or not companion_partition_settings(checkpoint["canonical_api_base"], checkpoint["resource_type"])
        or type(pages) is not int
        or type(rows) is not int
        or min(pages, rows) <= 0
        or not _is_resumable_transition_checkpoint(original_by_field)
    ):
        raise RuntimeError("provider_directory_highmark_companion_predecessor_invalid")
    return pages, rows


async def admitted_companion_partition(directory, context, resource):
    """Load the conversion without changing the endpoint's seeded scope hash."""
    if (
        context is None
        or not context.dataset_id
        or (settings := companion_partition_settings(context.canonical_api_base, resource)) is None
    ):
        return None, (0, 0)
    predecessor_by_field = await directory._fetch_pagination_checkpoint(context, resource)
    if predecessor_by_field.get("state") != "superseded":
        return None, (0, 0)
    predecessor_by_field = {**predecessor_by_field, "canonical_api_base": context.canonical_api_base}
    progress = retained_companion_cursor(directory, predecessor_by_field)
    successor_by_field = await directory._fetch_pagination_checkpoint(
        context, directory._last_updated_partition_checkpoint_resource_type(resource)
    )
    if not (
        context.lineage_verified
        and directory._has_matching_pagination_checkpoint_identity(predecessor_by_field, context)
        and directory._has_matching_pagination_checkpoint_identity(successor_by_field, context)
    ):
        raise RuntimeError("provider_directory_highmark_companion_successor_missing")
    return directory._build_partition_config(settings), progress


def with_retained_companion_progress(result, progress):
    """Report the accumulated traversal without modifying the window proof."""
    pages, rows = progress
    if not rows:
        return result
    # A successful window result reports unique rows after two complete traversals.
    window_observations = result.rows_fetched * 2 if result.complete else result.rows_fetched
    return replace(
        result,
        pages_fetched=result.pages_fetched + pages,
        rows_fetched=window_observations + rows,
        fetch_diagnostic={**(result.fetch_diagnostic or {}), "retained_ordinary_rows": rows},
    )


def search_next_link(directory, source_record, payload, resource_type, request_url):
    """Validate the search response and resolve its continuation before staging."""
    api_base = directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    # Highmark omits the Bundle type on issued tenant-root continuation responses.
    if (
        payload.get("type") is None
        and directory._canonical_base(request_url) == api_base
        and directory._is_trusted_fhir_pagination_url(source_record, api_base, request_url)
    ):
        payload = {**payload, "type": "searchset"}
    if not directory.source_selection.is_search_bundle_valid(directory, payload, resource_type):
        raise ValueError("highmark_invalid_search_bundle")
    try:
        next_link = directory._current_version_census_next_link(payload)
    except ValueError:
        raise ValueError("highmark_invalid_next_link") from None
    return directory._resolved_fhir_next_url(source_record, request_url, next_link, resource_type=resource_type)


def seed_rows(resources):
    """Use one source and checkpoint scope per partition."""
    return [
        {
            "id": f"highmark-{partition.lower()}",
            "org_name": org_name,
            "plan_name": f"{org_name} Provider Directory",
            "api_base": f"{API_ROOT}/{partition}",
            "auth_type": "api_key",
            "requires_api_key": True,
            "requires_registration": True,
            "fhir_version": "4.0.1",
            "source": "highmark-provider-directory",
            "source_url": SOURCE_URL,
            "is_medicaid_mco": partition in {"HMPAMS", "HMWVMS"},
            "metadata_json": {
                **_role_partition_acquisition(partition),
                "provider_directory_supported_resources": list(resources),
                "provider_directory_fully_enumerable_resources": list(resources),
                "provider_directory_expected_nonempty_resources": [
                    "InsurancePlan",
                    "PractitionerRole",
                    "Practitioner",
                    "Organization",
                    "Location",
                ],
                "provider_directory_resource_page_count_caps": {resource: PAGE_SIZE for resource in resources},
                "provider_directory_coverage_mode": "full",
                "provider_directory_acquisition_enabled": True,
            },
        }
        for partition, org_name in PARTITIONS.items()
    ]
