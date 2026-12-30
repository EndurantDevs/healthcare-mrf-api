# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Checked rooted and partitioned continuity for stopped native Source retries."""

import asyncio


def has_same_rooted_operation(params, current_params):
    """Preserve ordinary ancestry and require the complete immutable rooted operation."""
    if "rooted_graph" not in params and "rooted_graph" not in current_params:
        return True
    from process.provider_directory_rooted_graph_worker import validated_rooted_graph_task

    try:
        return validated_rooted_graph_task(params) == validated_rooted_graph_task(current_params)
    except ValueError:
        return False


def _is_rooted_route_parent(launch, params, current_params):
    from process.provider_directory_rooted_graph_source_contract import (
        PROVIDER_DIRECTORY_ROOTED_GRAPH_API_BASE,
        PROVIDER_DIRECTORY_ROOTED_GRAPH_SOURCE_ID,
    )

    return (
        launch.source_id == PROVIDER_DIRECTORY_ROOTED_GRAPH_SOURCE_ID
        and launch.endpoint_scope == PROVIDER_DIRECTORY_ROOTED_GRAPH_API_BASE
        and "rooted_graph" in params
        and has_same_rooted_operation(params, current_params)
    )


def _has_partition_audit_root(audit, launch, ancestor_by_field, params):
    root_key = "provider_directory_pagination_root_run_id"
    return root_key in audit and (
        audit[root_key] == launch.root_run_id
        or audit[root_key] is None
        and ancestor_by_field["run_id"] == launch.root_run_id
        and params.get(root_key) is None
    )


def _has_same_scope_params(params, current_params, *, extra_lineage_keys=()):
    """Compare immutable acquisition parameters while allowing exact lineage deltas."""
    lineage_keys = {
        "retry_of_run_id",
        "provider_directory_pagination_root_run_id",
        "provider_directory_pagination_attempt",
        *extra_lineage_keys,
    }
    return {key: param_value for key, param_value in params.items() if key not in lineage_keys} == {
        key: param_value for key, param_value in current_params.items() if key not in lineage_keys
    }


def _has_matching_source_audit(audit, launch, ancestor_by_field, params):
    """Verify the retained server-held audit matches the immutable source route."""
    return (
        type(audit) is dict
        and _has_partition_audit_root(audit, launch, ancestor_by_field, params)
        and audit.get("retry_of_run_id") == params.get("retry_of_run_id")
        and audit.get("source_ids") == [launch.source_id]
        and audit.get("provider_directory_endpoint_scope") == launch.endpoint_scope
        and audit.get("provider_directory_endpoint_scope_resolved") == launch.endpoint_scope
        and all(
            audit.get(key) is expected
            for key, expected in (
                ("allow_retained_pagination_reset", False),
                ("pagination_checkpoints_enabled", True),
                ("full_refresh", True),
                ("bulk_export", False),
            )
        )
        and all(type(audit.get(key)) is int and audit[key] == 0 for key in ("resource_limit", "page_limit"))
    )


def _is_canceled_completion_attempt(intermediate_by_field):
    """Return whether a canceled completion attempt carries terminalized stop proof."""
    from process.control_cancel import has_terminalized_active_worker_cancel_signal

    return intermediate_by_field.get("status") in {
        "canceled",
        "cancelled",
    } and has_terminalized_active_worker_cancel_signal(intermediate_by_field.get("cancel_signal"))


def _has_zero_fetch_completion_audit(audit_by_field, completion_request, *, is_canceled_completion):
    """Require zero written rows, no fetch statistics, and no candidate handoffs."""
    resource_rows_by_type = audit_by_field.get("resource_rows")
    has_no_fetch_stats = (
        audit_by_field.get("resource_fetch_stats") in (None, {})
        if is_canceled_completion
        else audit_by_field.get("resource_fetch_stats") == {}
    )
    return (
        type(resource_rows_by_type) is dict
        and resource_rows_by_type.keys() <= completion_request["retained_counts"].keys()
        and all(type(count) is int and count == 0 for count in resource_rows_by_type.values())
        and has_no_fetch_stats
        and not audit_by_field.get("source_candidate_handoffs")
    )


def _failed_completion_intermediate_parent(
    launch, intermediate_by_field, current_params, expected_run_id, completion_request, request_scope_by_field
):
    """Return the validated parent run id for one stopped zero-fetch completion attempt."""
    from process.import_completion_policy import validate_completion_request

    params_by_name = intermediate_by_field.get("params")
    audit_by_field = intermediate_by_field.get("source_audit")
    is_canceled_completion = _is_canceled_completion_attempt(intermediate_by_field)
    if (
        intermediate_by_field.get("run_id") != expected_run_id
        or not (intermediate_by_field.get("status") == "failed" or is_canceled_completion)
        or intermediate_by_field.get("started_at") is None
        or intermediate_by_field.get("finished_at") is None
        or type(params_by_name) is not dict
        or "rooted_graph" in params_by_name
        or "import_completion" not in params_by_name
        or params_by_name.get("allow_retained_pagination_reset") is not False
        or not _has_same_scope_params(params_by_name, current_params, extra_lineage_keys=("import_completion",))
        or not _has_matching_source_audit(audit_by_field, launch, intermediate_by_field, params_by_name)
        or not _has_zero_fetch_completion_audit(
            audit_by_field, completion_request, is_canceled_completion=is_canceled_completion
        )
    ):
        return None
    try:
        historical = validate_completion_request(params_by_name["import_completion"])
    except ValueError:
        return None
    parent_id = intermediate_by_field.get("retry_of_run_id")
    if (
        type(parent_id) is not str
        or parent_id != historical["retry_of_run_id"]
        or params_by_name.get("retry_of_run_id") != parent_id
        or parent_id == expected_run_id
        or {key: field_value for key, field_value in historical.items() if key != "retry_of_run_id"}
        != request_scope_by_field
    ):
        return None
    return parent_id


def _completion_chain_parent(launch, current_params, intermediates):
    """Validate one contiguous prefix of zero-fetch completion attempts."""
    from process.import_completion_policy import validate_completion_request

    raw_request = current_params.get("import_completion")
    if raw_request is None or current_params.get("allow_retained_pagination_reset") is not False:
        return None
    try:
        completion_request = validate_completion_request(raw_request)
    except ValueError:
        return None
    if (
        completion_request["acquisition_root_run_id"] != launch.root_run_id
        or completion_request["retry_of_run_id"] != launch.retry_of_run_id
    ):
        return None
    expected_run_id = launch.retry_of_run_id
    request_scope_by_field = {
        key: field_value for key, field_value in completion_request.items() if key != "retry_of_run_id"
    }
    for intermediate in intermediates:
        expected_run_id = _failed_completion_intermediate_parent(
            launch, intermediate, current_params, expected_run_id, completion_request, request_scope_by_field
        )
        if expected_run_id is None:
            return None
    return expected_run_id


def _is_canceled_completion_intermediate(launch, ancestor_by_field, current_params, *, intermediates=()):
    """Admit a canceled zero-fetch completion intermediate with stop proof."""
    return _is_canceled_completion_attempt(ancestor_by_field) and (
        _completion_chain_parent(launch, current_params, (*intermediates, ancestor_by_field)) is not None
    )


def _is_import_completion_route_parent(launch, ancestor_by_field, current_params, *, intermediates=()):
    """Admit a stopped acquisition parent for a validated import-completion chain."""
    params = ancestor_by_field["params"]
    if (
        "rooted_graph" in params
        or "import_completion" in params
        or ancestor_by_field.get("started_at") is None
        or params.get("allow_retained_pagination_reset") is not False
        or not _has_same_scope_params(params, current_params, extra_lineage_keys=("import_completion",))
        or not _has_matching_source_audit(ancestor_by_field.get("source_audit"), launch, ancestor_by_field, params)
    ):
        return False
    return _completion_chain_parent(launch, current_params, intermediates) == ancestor_by_field.get("run_id")


def _partition_audit_group(launch, ancestor_by_field, current_params, *, allow_proxy_audit=False):
    """Use the retained server audit, never a request-supplied strategy claim."""
    params = ancestor_by_field["params"]
    audit = ancestor_by_field.get("source_audit")
    if (
        "rooted_graph" in params
        or ancestor_by_field.get("started_at") is None
        or params.get("allow_retained_pagination_reset") is not False
        or not _has_same_scope_params(params, current_params)
        or not _has_matching_source_audit(audit, launch, ancestor_by_field, params)
    ):
        return None
    proxy = audit.get("source_http_proxy")
    if allow_proxy_audit:
        if type(proxy) is not dict or proxy.get("binding") is None or proxy.get("cooldowns") is None:
            return None
    elif proxy is not None and (
        type(proxy) is not dict
        or proxy.get("binding") is not None
        or proxy.get("cooldowns") is not None
        or proxy.get("enabled") is True
    ):
        return None
    groups = audit.get("active_source_groups")
    if type(groups) is not list or len(groups) != 1 or type(groups[0]) is not dict:
        return None
    group = groups[0]
    if (
        group.get("source_ids") != [launch.source_id]
        or type(group.get("source_count")) is not int
        or group["source_count"] != 1
        or group.get("api_base") != launch.endpoint_scope
    ):
        return None
    return group


def _is_unserved_partition_resource(timings, resource_rows, resource_name):
    """Allow an unserved resource omitted from scans only when untouched."""
    timing = timings.get(resource_name)
    if (
        type(timing) is not dict
        or timing.get("fetch_mode") != "not_started"
        or timing.get("timing_scope") != "unavailable"
        or timing.get("timing_available") is not False
    ):
        return False
    if resource_rows is None:
        return True
    if type(resource_rows) is not dict:
        return False
    row_count = resource_rows.get(resource_name, 0)
    return type(row_count) is int and row_count == 0


def _is_partition_route_parent(launch, ancestor_by_field, current_params):
    """Admit strategy continuity; Source still verifies the full checkpoint and input proof."""
    from process.provider_directory_fhir import _selected_resources

    group = _partition_audit_group(launch, ancestor_by_field, current_params)
    if group is None:
        return False
    resources = set(_selected_resources(ancestor_by_field["params"].get("resources")))
    timings, scans = group.get("resource_fetch_timing"), group.get("resource_scans")
    if (
        not resources
        or type(timings) is not dict
        or type(scans) is not dict
        or set(timings) != resources
        or not scans
        or not set(scans).issubset(resources)
        or any(type(timing) is not dict or type(timing.get("fetch_mode")) is not str for timing in timings.values())
    ):
        return False
    omitted_resources = resources - set(scans)
    resource_rows = ancestor_by_field.get("source_audit", {}).get("resource_rows")
    if any(not _is_unserved_partition_resource(timings, resource_rows, name) for name in omitted_resources):
        return False
    partitioned_resources = {
        name for name, timing in timings.items() if timing.get("fetch_mode") == "last_updated_partition"
    }
    if not partitioned_resources:
        return False
    for name, scan in scans.items():
        if type(scan) is not dict or scan.get("error") is not None or type(scan.get("complete")) is not bool:
            return False
        if name in partitioned_resources:
            if scan.get("state") not in {"fetching", "complete"} or scan["complete"] != (scan["state"] == "complete"):
                return False
        elif (
            scan.get("state") != "complete"
            or scan["complete"] is not True
            or type(scan.get("pages_processed")) is not int
            or scan["pages_processed"] < 1
            or type(scan.get("rows_processed")) is not int
            or scan["rows_processed"] < 0
        ):
            return False
    return True


def _has_valid_scan_counts(scan, *, is_optional=False):
    pages = scan.get("pages_processed")
    rows = scan.get("rows_processed")
    has_valid_pages = (is_optional and pages is None) or (type(pages) is int and pages >= 0)
    has_valid_rows = (is_optional and rows is None) or (type(rows) is int and rows >= 0)
    return has_valid_pages and has_valid_rows


def _is_valid_anthem_scan(scan):
    """Validate one Anthem resource scan snapshot for stopped-parent continuity."""
    if type(scan) is not dict or type(scan.get("complete")) is not bool:
        return False
    state = scan.get("state")
    if state not in {"fetching", "retry_wait", "complete", "incomplete"} or scan["complete"] != (state == "complete"):
        return False
    scan_error = scan.get("error")
    if state == "complete":
        return scan_error is None and _has_valid_scan_counts(scan)
    if state == "incomplete":
        return type(scan_error) is str and bool(scan_error.strip()) and _has_valid_scan_counts(scan, is_optional=True)
    if state == "retry_wait":
        return (
            type(scan_error) is str
            and bool(scan_error.strip())
            and type(scan.get("attempt")) is int
            and scan["attempt"] >= 2
            and _has_valid_scan_counts(scan, is_optional=True)
        )
    has_recovered_attempt_error = type(scan_error) is str and type(scan.get("attempt")) is int and scan["attempt"] >= 2
    return scan_error is None or has_recovered_attempt_error


def _is_anthem_route_parent(launch, ancestor_by_field, current_params):
    """Admit stopped Anthem partitioned runs while Source still validates every checkpoint."""
    from process import provider_directory_anthem as anthem
    from process.provider_directory_fhir import _selected_resources

    if launch.source_id != anthem.SOURCE_ID or launch.endpoint_scope != anthem.API_BASE:
        return False
    group = _partition_audit_group(launch, ancestor_by_field, current_params)
    if group is None:
        return False
    selected_resources = set(_selected_resources(ancestor_by_field["params"].get("resources")))
    anthem_resources = selected_resources.intersection(anthem.RESOURCES)
    timings, scans = group.get("resource_fetch_timing"), group.get("resource_scans")
    allowed_modes = {"initializing", "census", "checkpointed_paged", "checkpoint_complete", "not_started"}
    if not anthem_resources or type(timings) is not dict or type(scans) is not dict:
        return False
    if (
        not anthem_resources.issubset(timings)
        or not anthem_resources.issubset(scans)
        or not all(_is_unserved_scan(scans[name]) for name in set(scans) - anthem_resources)
        or any(
            type(timings[name]) is not dict or timings[name].get("fetch_mode") not in allowed_modes
            for name in anthem_resources
        )
    ):
        return False
    return all(_is_valid_anthem_scan(scans[name]) for name in anthem_resources)


def _is_unserved_scan(scan):
    """Accept the snapshot recorded for a resource the source does not serve: never fetched, no error, no counts."""
    return (
        type(scan) is dict
        and scan.get("state") == "unavailable"
        and scan.get("complete") is False
        and scan.get("error") is None
        and scan.get("rows_processed") is None
        and scan.get("pages_processed") is None
    )


def _is_molina_route_parent(launch, ancestor_by_field, current_params):
    """Admit stopped proxied Molina runs while preserving proxy cooldown lineage."""
    from api.provider_directory_source_worker import FHIRSourcePublicationLaunch
    from process import provider_directory_molina as molina
    from process.control_cancel import has_terminalized_active_worker_cancel_signal
    from process.provider_directory_fhir import _selected_resources

    is_publication_launch = type(launch) is FHIRSourcePublicationLaunch
    if (
        launch.source_id != molina.SOURCE_ID
        or launch.endpoint_scope != molina.API_BASE
        or (
            bool(launch.pool_secret_name)
            if is_publication_launch and not launch.edition_secret
            else not launch.pool_secret_name
        )
        or ancestor_by_field.get("source_http_proxy_binding") is None
        or ancestor_by_field.get("source_http_proxy_cooldowns") is None
        or not has_terminalized_active_worker_cancel_signal(ancestor_by_field.get("cancel_signal"))
    ):
        return False
    group = _partition_audit_group(launch, ancestor_by_field, current_params, allow_proxy_audit=True)
    if group is None:
        return False
    selected_resources = set(_selected_resources(ancestor_by_field["params"].get("resources")))
    timings, scans = group.get("resource_fetch_timing"), group.get("resource_scans")
    allowed_modes = {
        "initializing",
        "census",
        "checkpointed_paged",
        "checkpoint_complete",
        "not_started",
        "molina_cursormark_partitioned",
    }
    if (
        not selected_resources
        or type(timings) is not dict
        or type(scans) is not dict
        or not selected_resources.issubset(timings)
        or set(scans) != selected_resources
        or any(
            type(timings[name]) is not dict or timings[name].get("fetch_mode") not in allowed_modes
            for name in selected_resources
        )
    ):
        return False
    return all(_is_valid_anthem_scan(scan) for scan in scans.values())


def _is_bcbs_mi_route_parent(launch, ancestor_by_field, current_params):
    """Admit stopped proxied BCBS Michigan runs while preserving proxy cooldown lineage."""
    from api.provider_directory_source_worker import FHIRSourcePublicationLaunch
    from process import provider_directory_bcbs_mi as bcbs_mi
    from process.control_cancel import has_terminalized_active_worker_cancel_signal
    from process.provider_directory_fhir import _selected_resources

    is_publication_launch = type(launch) is FHIRSourcePublicationLaunch
    if (
        launch.source_id != bcbs_mi.SOURCE_ID
        or launch.endpoint_scope != bcbs_mi.API_BASE
        or (
            bool(launch.pool_secret_name)
            if is_publication_launch and not launch.edition_secret
            else not launch.pool_secret_name
        )
        or ancestor_by_field.get("source_http_proxy_binding") is None
        or ancestor_by_field.get("source_http_proxy_cooldowns") is None
        or not has_terminalized_active_worker_cancel_signal(ancestor_by_field.get("cancel_signal"))
    ):
        return False
    group = _partition_audit_group(launch, ancestor_by_field, current_params, allow_proxy_audit=True)
    if group is None:
        return False
    selected_resources = set(_selected_resources(ancestor_by_field["params"].get("resources")))
    bcbs_mi_resources = selected_resources.intersection(bcbs_mi.CRAWLED_RESOURCES)
    timings, scans = group.get("resource_fetch_timing"), group.get("resource_scans")
    allowed_modes = {"initializing", "census", "checkpointed_paged", "checkpoint_complete", "not_started"}
    if (
        not bcbs_mi_resources
        or type(timings) is not dict
        or type(scans) is not dict
        or not bcbs_mi_resources.issubset(timings)
        or set(scans) != bcbs_mi_resources
        or any(
            type(timings[name]) is not dict or timings[name].get("fetch_mode") not in allowed_modes
            for name in bcbs_mi_resources
        )
    ):
        return False
    return all(_is_valid_anthem_scan(scan) for scan in scans.values())


def _has_valid_centene_scans(selected_resources, centene_resources, group, resource_rows):
    """Verify sequential Centene scan snapshots and keep unstarted resources untouched."""
    timings, scans = group.get("resource_fetch_timing"), group.get("resource_scans")
    allowed_modes = {"initializing", "census", "checkpointed_paged", "checkpoint_complete", "not_started"}
    if not centene_resources or type(timings) is not dict or type(scans) is not dict:
        return False
    if (
        not selected_resources.issubset(timings)
        or not scans
        or not set(scans).issubset(centene_resources)
        or any(
            type(timings[name]) is not dict or timings[name].get("fetch_mode") not in allowed_modes
            for name in centene_resources
        )
    ):
        return False
    if any(
        not _is_unserved_partition_resource(timings, resource_rows, name) for name in selected_resources - set(scans)
    ):
        return False
    return all(_is_valid_anthem_scan(scan) for scan in scans.values())


def _is_centene_route_parent(launch, ancestor_by_field, current_params):
    """Admit stopped proxied Centene runs while preserving proxy cooldown lineage."""
    from api.provider_directory_source_worker import FHIRSourcePublicationLaunch
    from process import provider_directory_centene as centene
    from process.control_cancel import has_terminalized_active_worker_cancel_signal
    from process.provider_directory_fhir import _selected_resources

    is_publication_launch = type(launch) is FHIRSourcePublicationLaunch
    if (
        launch.source_id != centene.SOURCE_ID
        or launch.endpoint_scope != centene.API_BASE
        or (
            bool(launch.pool_secret_name)
            if is_publication_launch and not launch.edition_secret
            else not launch.pool_secret_name
        )
        or ancestor_by_field.get("source_http_proxy_binding") is None
        or ancestor_by_field.get("source_http_proxy_cooldowns") is None
        or not has_terminalized_active_worker_cancel_signal(ancestor_by_field.get("cancel_signal"))
    ):
        return False
    group = _partition_audit_group(launch, ancestor_by_field, current_params, allow_proxy_audit=True)
    if group is None:
        return False
    selected_resources = set(_selected_resources(ancestor_by_field["params"].get("resources")))
    centene_resources = selected_resources.intersection(centene.RESOURCES)
    resource_rows = ancestor_by_field.get("source_audit", {}).get("resource_rows")
    return _has_valid_centene_scans(selected_resources, centene_resources, group, resource_rows)


def _has_valid_first_health_capture(capture_by_field):
    """Verify recorded First Health directory capture progress counters are non-negative integers."""
    if type(capture_by_field) is not dict or not capture_by_field:
        return False
    page_keys = (
        "pages_fetched",
        "pages_expected",
        "details_fetched",
        "unique_providers",
        "provider_rows_captured",
    )
    if all(key in capture_by_field for key in page_keys):
        return all(type(capture_by_field[key]) is int and capture_by_field[key] >= 0 for key in page_keys)
    discovered = capture_by_field.get("first_health_slices_discovered")
    return type(discovered) is int and discovered >= 0


def _is_first_health_route_parent(launch, ancestor_by_field, current_params):
    """Admit stopped proxied First Health runs while preserving proxy cooldown lineage."""
    from api.provider_directory_source_worker import FHIRSourcePublicationLaunch
    from process import first_health_directory_integration as first_health
    from process.control_cancel import has_terminalized_active_worker_cancel_signal
    from process.provider_directory_fhir import _selected_resources

    is_publication_launch = type(launch) is FHIRSourcePublicationLaunch
    if (
        launch.source_id != first_health.SOURCE_ID
        or launch.endpoint_scope != first_health.ENDPOINT_SCOPE
        or (
            bool(launch.pool_secret_name)
            if is_publication_launch and not launch.edition_secret
            else not launch.pool_secret_name
        )
        or ancestor_by_field.get("source_http_proxy_binding") is None
        or ancestor_by_field.get("source_http_proxy_cooldowns") is None
        or not has_terminalized_active_worker_cancel_signal(ancestor_by_field.get("cancel_signal"))
    ):
        return False
    group = _partition_audit_group(launch, ancestor_by_field, current_params, allow_proxy_audit=True)
    if group is None:
        return False
    audit_by_field = ancestor_by_field.get("source_audit")
    selected_resources = set(_selected_resources(ancestor_by_field["params"].get("resources")))
    timings = group.get("resource_fetch_timing")
    resource_rows_by_type = audit_by_field.get("resource_rows")
    if (
        not selected_resources
        or type(timings) is not dict
        or not selected_resources.issubset(timings)
        or any(
            type(timings[name]) is not dict or timings[name].get("fetch_mode") != "not_started"
            for name in selected_resources
        )
        or not _has_valid_first_health_capture(group.get("directory_capture"))
        or type(resource_rows_by_type) is not dict
        or not selected_resources.issubset(resource_rows_by_type)
        or any(type(count) is not int or count != 0 for count in resource_rows_by_type.values())
        or audit_by_field.get("resource_fetch_stats") != {}
        or bool(audit_by_field.get("source_candidate_handoffs"))
    ):
        return False
    return True


def _specialized_stopped_route_scopes():
    """Return source scopes handled by dedicated stopped-retry validators."""
    from process import first_health_directory_integration as first_health
    from process import provider_directory_anthem as anthem
    from process import provider_directory_bcbs_mi as bcbs_mi
    from process import provider_directory_centene as centene
    from process import provider_directory_molina as molina
    from process.provider_directory_rooted_graph_source_contract import (
        PROVIDER_DIRECTORY_ROOTED_GRAPH_API_BASE,
        PROVIDER_DIRECTORY_ROOTED_GRAPH_SOURCE_ID,
    )

    return frozenset(
        {
            (PROVIDER_DIRECTORY_ROOTED_GRAPH_SOURCE_ID, PROVIDER_DIRECTORY_ROOTED_GRAPH_API_BASE),
            (anthem.SOURCE_ID, anthem.API_BASE),
            (molina.SOURCE_ID, molina.API_BASE),
            (bcbs_mi.SOURCE_ID, bcbs_mi.API_BASE),
            (centene.SOURCE_ID, centene.API_BASE),
            (first_health.SOURCE_ID, first_health.ENDPOINT_SCOPE),
        }
    )


def _stopped_proxy_mode(launch, ancestor_by_field):
    """Return True for valid proxied lineage, False for direct, or None on proxy drift."""
    from api.provider_directory_source_worker import FHIRSourcePublicationLaunch

    binding = ancestor_by_field.get("source_http_proxy_binding")
    cooldowns = ancestor_by_field.get("source_http_proxy_cooldowns")
    if binding is None and cooldowns is None:
        return None if launch.pool_secret_name else False
    is_publication_launch = type(launch) is FHIRSourcePublicationLaunch
    has_expected_pool = (
        not launch.pool_secret_name
        if is_publication_launch and not launch.edition_secret
        else bool(launch.pool_secret_name)
    )
    if (
        not has_expected_pool
        or type(binding) is not dict
        or binding.get("source_id") != launch.source_id
        or binding.get("endpoint_scope") != launch.endpoint_scope
        or cooldowns is None
    ):
        return None
    return True


def _has_valid_checkpointed_paged_scans(selected_resources, group, resource_rows):
    """Verify sequential checkpointed-paged scan snapshots and untouched omitted resources."""
    timings, scans = group.get("resource_fetch_timing"), group.get("resource_scans")
    active_modes = {"initializing", "census", "checkpointed_paged", "checkpoint_complete"}
    if (
        not selected_resources
        or type(timings) is not dict
        or type(scans) is not dict
        or not selected_resources.issubset(timings)
        or not scans
        or not set(scans).issubset(selected_resources)
    ):
        return False
    if any(
        not _is_unserved_partition_resource(timings, resource_rows, name) for name in selected_resources - set(scans)
    ):
        return False
    has_active_scan = False
    for name, scan in scans.items():
        timing = timings.get(name)
        if type(timing) is not dict:
            return False
        fetch_mode = timing.get("fetch_mode")
        if _is_unserved_scan(scan):
            if fetch_mode != "not_started":
                return False
            continue
        if fetch_mode not in active_modes or not _is_valid_anthem_scan(scan):
            return False
        has_active_scan = True
    return has_active_scan


def _is_checkpointed_paged_route_parent(launch, ancestor_by_field, current_params):
    """Admit stopped standard checkpointed-paged runs with verified stop proof and proxy parity."""
    from process.control_cancel import has_terminalized_active_worker_cancel_signal
    from process.provider_directory_fhir import _selected_resources

    if (launch.source_id, launch.endpoint_scope) in _specialized_stopped_route_scopes():
        return False
    if not has_terminalized_active_worker_cancel_signal(ancestor_by_field.get("cancel_signal")):
        return False
    allow_proxy_audit = _stopped_proxy_mode(launch, ancestor_by_field)
    if allow_proxy_audit is None:
        return False
    group = _partition_audit_group(launch, ancestor_by_field, current_params, allow_proxy_audit=allow_proxy_audit)
    if group is None:
        return False
    selected_resources = set(_selected_resources(ancestor_by_field["params"].get("resources")))
    resource_rows = ancestor_by_field.get("source_audit", {}).get("resource_rows")
    return _has_valid_checkpointed_paged_scans(selected_resources, group, resource_rows)


async def is_stopped_source_route_parent(connection, launch, ancestor_by_field, current_params, *, intermediates=()):
    """Admit a checked predecessor only while its exact worker is freshly stopped."""
    from api import control_workers as workers
    from api.provider_directory_cms_registry_stop import require_worker_presence
    from api.provider_directory_source_worker import FHIRSourcePublicationLaunch, FHIRSourceWorkerLaunch

    params = ancestor_by_field.get("params")
    if (
        type(launch) not in (FHIRSourceWorkerLaunch, FHIRSourcePublicationLaunch)
        or ancestor_by_field.get("run_id") == launch.run_id
        or ancestor_by_field.get("status") not in {"canceled", "cancelled"}
        or ancestor_by_field.get("finished_at") is None
        or type(params) is not dict
        or type(current_params) is not dict
        or ancestor_by_field.get("run_id") == launch.root_run_id
        and (
            ancestor_by_field.get("retry_of_run_id") is not None
            or params.get("retry_of_run_id") is not None
            or params.get("provider_directory_pagination_root_run_id") not in (None, launch.root_run_id)
        )
    ):
        return False
    has_no_proxy_audit = (
        ancestor_by_field.get("source_http_proxy_binding") is None
        and ancestor_by_field.get("source_http_proxy_cooldowns") is None
    )
    if not (
        _is_import_completion_route_parent(launch, ancestor_by_field, current_params, intermediates=intermediates)
        or _is_canceled_completion_intermediate(launch, ancestor_by_field, current_params, intermediates=intermediates)
        or _is_molina_route_parent(launch, ancestor_by_field, current_params)
        or _is_bcbs_mi_route_parent(launch, ancestor_by_field, current_params)
        or _is_centene_route_parent(launch, ancestor_by_field, current_params)
        or _is_first_health_route_parent(launch, ancestor_by_field, current_params)
        or _is_checkpointed_paged_route_parent(launch, ancestor_by_field, current_params)
        or has_no_proxy_audit
        and (
            type(launch) is FHIRSourceWorkerLaunch
            and _is_rooted_route_parent(launch, params, current_params)
            or _is_partition_route_parent(launch, ancestor_by_field, current_params)
            or _is_anthem_route_parent(launch, ancestor_by_field, current_params)
        )
    ):
        return False
    await workers.acquire_control_run_worker_action_lock(connection, ancestor_by_field["run_id"])
    try:
        presence = await asyncio.to_thread(
            workers.exact_worker_presence,
            {"run_id": ancestor_by_field["run_id"], "importer": "provider-directory-fhir"},
        )
        return require_worker_presence(presence)["stopped"]
    except Exception:
        return False
