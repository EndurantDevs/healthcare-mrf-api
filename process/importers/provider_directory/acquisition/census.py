# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""CareSource opaque cursor census and current-version pre/post census helpers."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from typing import Any

from db.models import db
from process import provider_directory_fhir_response as fhir_response
from process import provider_directory_source_selection as source_selection
from process.importers.provider_directory.acquisition.http_fetch import (
    _fetch_cooldown_checkpoint_page,
    _fetch_source_json,
    _is_transient_source_fetch_failure,
)
from process.importers.provider_directory.acquisition.last_updated_plan import (
    _last_updated_partition_retry_not_before,
    _validate_last_updated_partition_count_payload,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.pagination import CareSourceCensusFetch as CareSourceCensusFetch
from process.importers.provider_directory.pagination import (
    CareSourceOpaqueCursorOutcome as CareSourceOpaqueCursorOutcome,
)
from process.importers.provider_directory.pagination import CurrentVersionCensusFetch as CurrentVersionCensusFetch
from process.importers.provider_directory.pagination import CurrentVersionCensusOutcome as CurrentVersionCensusOutcome
from process.importers.provider_directory.pagination import (
    CurrentVersionCensusTerminalState as CurrentVersionCensusTerminalState,
)
from process.importers.provider_directory.pagination import (
    _current_version_census_page_count as _current_version_census_page_count,
)
from process.importers.provider_directory.pagination import (
    _CurrentVersionCensusTerminalProofRejected as _CurrentVersionCensusTerminalProofRejected,
)
from process.provider_directory_caresource import COUNT_REFUSED as CARESOURCE_COUNT_REFUSED
from process.provider_directory_caresource import census_url as _caresource_census_url
from process.provider_directory_caresource import is_count_refused as _is_caresource_count_refused
from process.provider_directory_caresource import proof_failure as _caresource_proof_failure
from process.provider_directory_fetch_types import (
    PaginationCheckpointContext,
    PaginationResumeState,
    ResourceFetchResult,
)
from process.provider_directory_fhir_census_binding import (
    CurrentVersionCensusContract,
    current_version_census_contract,
    current_version_census_count_url,
)
from process.provider_directory_fhir_census_execution import (
    CURRENT_VERSION_CENSUS_BLOCKED_ERROR,
    CURRENT_VERSION_CENSUS_FETCH_MODE,
    CURRENT_VERSION_CENSUS_RETRYABLE_ERROR,
    SERVER_ISSUED_SUBSET_FETCH_MODE,
    current_version_census_completed_proof,
    current_version_census_initial_proof,
    current_version_census_persisted_pre_count,
    current_version_census_terminal_attempt_proof,
    validated_current_version_census_completed_proof,
    validated_current_version_census_total,
)
from process.provider_directory_fhir_subset_completion import SERVER_ISSUED_SUBSET_REQUIRED_VERSION
from process.provider_directory_source_checkpoint_control import source_checkpoint_transaction
from process.provider_directory_time_partition import CountKind

__all__ = (
    "_caresource_persisted_pre_count",
    "_caresource_proof_error_result",
    "_caresource_unique_candidate_count",
    "_create_current_version_pre_count_proof",
    "_current_version_census_candidate_parity_error",
    "_current_version_census_error_result",
    "_current_version_census_fetch_mode",
    "_current_version_census_pre_count_error",
    "_current_version_census_resume_error",
    "_current_version_census_resume_proof",
    "_fetch_caresource_census_count",
    "_fetch_current_version_census_count",
    "_finish_caresource_opaque_cursor_census",
    "_finish_current_version_census",
    "_is_caresource_base",
    "_is_caresource_opaque_cursor_census",
    "_is_current_version_census_enabled",
    "_persist_current_version_post_count_failure",
    "_persist_current_version_terminal_success",
    "_prepare_caresource_pre_census",
    "_prepare_current_version_pre_census",
)


def _is_caresource_opaque_cursor_census(
    source_record: dict[str, Any],
    checkpoint_context: PaginationCheckpointContext | None,
) -> bool:
    return bool(
        checkpoint_context is not None
        and checkpoint_context.dataset_id
        and monolith_override("current_version_census_contract", current_version_census_contract)(source_record) is None
        and (
            monolith_override("_is_caresource_base", _is_caresource_base)(source_record)
            or monolith_attr("_source_metadata")(source_record).get("provider_directory_opaque_cursor_census") is True
        )
    )


def _is_caresource_base(source_record: dict[str, Any]) -> bool:
    api_base = monolith_attr("_canonical_base")(
        source_record.get("canonical_api_base") or source_record.get("api_base")
    )
    return api_base == monolith_attr("CARESOURCE_PROVIDER_DIRECTORY_BASE")


async def _fetch_caresource_census_count(
    source_record: dict[str, Any],
    start_url: str,
    *,
    timeout: int,
    deadline_at: float | None = None,
) -> CareSourceCensusFetch:
    census_url = monolith_override("_caresource_census_url", _caresource_census_url)(start_url)
    fetch_result, _deadline_blocked = await monolith_override(
        "_fetch_cooldown_checkpoint_page", _fetch_cooldown_checkpoint_page
    )(
        source_record,
        census_url,
        (None, None, "TimeoutError: census deadline reached", 0),
        timeout=timeout,
        deadline_at=deadline_at,
    )
    status_code, response_payload, fetch_error, _elapsed = fetch_result
    if status_code != 200 or fetch_error:
        failure_detail = fetch_error or f"http_{status_code}"
        is_transient = monolith_override("_is_transient_source_fetch_failure", _is_transient_source_fetch_failure)(
            status_code, fetch_error
        )
        return CareSourceCensusFetch(
            count=None,
            error=failure_detail,
            transient=is_transient,
            retry_not_before=(
                monolith_override("_last_updated_partition_retry_not_before", _last_updated_partition_retry_not_before)(
                    source_record,
                    census_url,
                    status_code,
                    response_payload,
                    fetch_error,
                    max_delay_seconds=monolith_override("source_selection", source_selection).retry_after_limit(
                        monolith_module(), source_record
                    ),
                )
                if is_transient
                else None
            ),
        )
    count_fetch = monolith_override(
        "_validate_last_updated_partition_count_payload", _validate_last_updated_partition_count_payload
    )(response_payload)
    observation = count_fetch.observation
    if observation is None or observation.kind is not CountKind.EXACT:
        return CareSourceCensusFetch(
            count=None,
            error=count_fetch.error or "count_not_exact",
        )
    return CareSourceCensusFetch(count=observation.count)


def _caresource_proof_error_result(
    model: type,
    proof_by_field: dict[str, Any],
    error: str,
    *,
    rows_processed: int,
    pages_processed: int,
    retryable: bool,
    retry_not_before: str | None = None,
) -> ResourceFetchResult:
    error_prefix = (
        monolith_attr("CARESOURCE_OPAQUE_CURSOR_RETRYABLE_ERROR")
        if retryable
        else monolith_attr("CARESOURCE_OPAQUE_CURSOR_BLOCKED_ERROR")
    )
    return ResourceFetchResult(
        model=model,
        rows=[],
        rows_fetched=rows_processed,
        rows_written=0,
        pages_fetched=pages_processed,
        complete=False,
        row_limit_reached=False,
        page_limit_reached=False,
        hard_page_limit_reached=False,
        next_url_remaining=retryable,
        error=f"{error_prefix}:{error}",
        fetch_mode=monolith_attr("CARESOURCE_OPAQUE_CURSOR_FETCH_MODE"),
        retry_not_before=retry_not_before,
        fetch_diagnostic=proof_by_field,
    )


def _caresource_persisted_pre_count(
    completeness: dict[str, Any],
) -> tuple[int | None, str | None]:
    if not completeness:
        return None, None
    if completeness.get("strategy_version") != monolith_attr("CARESOURCE_OPAQUE_CURSOR_STRATEGY_VERSION"):
        return None, "checkpoint_strategy_mismatch"
    if monolith_override("_is_caresource_count_refused", _is_caresource_count_refused)(completeness):
        return None, None
    pre_count = completeness.get("pre_count")
    if isinstance(pre_count, bool) or not isinstance(pre_count, int) or pre_count < 0:
        return None, "checkpoint_pre_count_invalid"
    return pre_count, None


async def _prepare_caresource_pre_census(
    source_record: dict[str, Any],
    resource_type: str,
    model: type,
    checkpoint_context: PaginationCheckpointContext,
    resume_state: PaginationResumeState,
    start_url: str,
    *,
    timeout: int,
    deadline_at: float | None = None,
) -> dict[str, Any] | ResourceFetchResult:
    proof_error_fn = monolith_override("_caresource_proof_error_result", _caresource_proof_error_result)
    persisted_pre_count, persisted_error = monolith_override(
        "_caresource_persisted_pre_count", _caresource_persisted_pre_count
    )(resume_state.completeness)
    persisted_error = persisted_error or await monolith_override(
        "fhir_response", fhir_response
    ).opaque_terminal_resume_error(monolith_module(), checkpoint_context, resource_type, resume_state)
    if persisted_error:
        return proof_error_fn(
            model,
            dict(resume_state.completeness),
            persisted_error,
            rows_processed=resume_state.rows_processed,
            pages_processed=resume_state.pages_processed,
            retryable=False,
        )
    if persisted_pre_count is not None or monolith_override(
        "_is_caresource_count_refused", _is_caresource_count_refused
    )(resume_state.completeness):
        return dict(resume_state.completeness)
    census_fetch = await monolith_override("_fetch_caresource_census_count", _fetch_caresource_census_count)(
        source_record, start_url, timeout=timeout, deadline_at=deadline_at
    )
    count_refused_code = monolith_override("CARESOURCE_COUNT_REFUSED", CARESOURCE_COUNT_REFUSED)
    is_count_refused = census_fetch.error == count_refused_code and monolith_override(
        "_is_caresource_base", _is_caresource_base
    )(source_record)
    strategy_version = monolith_attr("CARESOURCE_OPAQUE_CURSOR_STRATEGY_VERSION")
    if census_fetch.count is None and not is_count_refused:
        return proof_error_fn(
            model,
            {"strategy_version": strategy_version, "verified": False},
            f"pre_census_{census_fetch.error or 'failed'}",
            rows_processed=resume_state.rows_processed,
            pages_processed=resume_state.pages_processed,
            retryable=census_fetch.transient,
            retry_not_before=census_fetch.retry_not_before,
        )
    proof_by_field = {
        "strategy_version": strategy_version,
        "verified": False,
        **({"count_refused": count_refused_code} if is_count_refused else {"pre_count": census_fetch.count}),
    }
    await monolith_attr("_save_pagination_checkpoint_completeness")(checkpoint_context, resource_type, proof_by_field)
    return proof_by_field


async def _caresource_unique_candidate_count(
    context: PaginationCheckpointContext,
    resource_type: str,
) -> int:
    from process.provider_directory_generic_source_adapters import candidate_resource_count

    if not context.dataset_id:
        raise RuntimeError("provider_directory_caresource_dataset_id_missing")
    return await candidate_resource_count(monolith_module(), context, resource_type)


async def _finish_caresource_opaque_cursor_census(
    source_record: dict[str, Any],
    resource_type: str,
    checkpoint_context: PaginationCheckpointContext,
    start_url: str,
    proof_by_field: dict[str, Any],
    *,
    timeout: int,
    deadline_at: float | None = None,
    rows_processed: int,
) -> CareSourceOpaqueCursorOutcome:
    is_count_refused = monolith_override("_is_caresource_count_refused", _is_caresource_count_refused)(proof_by_field)
    save_completeness = monolith_attr("_save_pagination_checkpoint_completeness")
    post_census = CareSourceCensusFetch(count=None)
    if not is_count_refused:
        post_census = await monolith_override("_fetch_caresource_census_count", _fetch_caresource_census_count)(
            source_record, start_url, timeout=timeout, deadline_at=deadline_at
        )
    if post_census.count is None and not is_count_refused:
        failed_proof_by_field = {**proof_by_field, "verified": False, "processed_rows": rows_processed}
        await save_completeness(checkpoint_context, resource_type, failed_proof_by_field)
        return CareSourceOpaqueCursorOutcome(
            proof=failed_proof_by_field,
            error=f"post_census_{post_census.error or 'failed'}",
            retryable=post_census.transient,
            retry_not_before=post_census.retry_not_before,
        )
    unique_candidate_rows = await monolith_override(
        "_caresource_unique_candidate_count", _caresource_unique_candidate_count
    )(checkpoint_context, resource_type)
    completed_proof_by_field = {
        **proof_by_field,
        "processed_rows": rows_processed,
        "unique_candidate_rows": unique_candidate_rows,
        "verified": False,
    }
    if post_census.count is not None:
        completed_proof_by_field["post_count"] = post_census.count
    proof_failure = monolith_override("_caresource_proof_failure", _caresource_proof_failure)(completed_proof_by_field)
    completed_proof_by_field["verified"] = proof_failure is None
    if proof_failure:
        completed_proof_by_field["failure"] = proof_failure
    await save_completeness(checkpoint_context, resource_type, completed_proof_by_field)
    return CareSourceOpaqueCursorOutcome(proof=completed_proof_by_field, error=proof_failure)


def _is_current_version_census_enabled(
    source_record: dict[str, Any],
    checkpoint_context: PaginationCheckpointContext | None,
) -> bool:
    return bool(
        checkpoint_context is not None
        and checkpoint_context.dataset_id
        and monolith_override("current_version_census_contract", current_version_census_contract)(source_record)
        is not None
    )


async def _fetch_current_version_census_count(
    source_record: dict[str, Any],
    start_url: str,
    *,
    timeout: int,
) -> CurrentVersionCensusFetch:
    census_url = monolith_override("current_version_census_count_url", current_version_census_count_url)(start_url)
    status_code, response_payload, fetch_error, _elapsed = await monolith_override(
        "_fetch_source_json", _fetch_source_json
    )(
        source_record,
        census_url,
        timeout=timeout,
    )
    if status_code != 200 or fetch_error:
        failure_detail = fetch_error or f"http_{status_code}"
        is_transient = monolith_override("_is_transient_source_fetch_failure", _is_transient_source_fetch_failure)(
            status_code,
            fetch_error,
        )
        return CurrentVersionCensusFetch(
            count=None,
            error=failure_detail,
            transient=is_transient,
            retry_not_before=(
                monolith_override("_last_updated_partition_retry_not_before", _last_updated_partition_retry_not_before)(
                    source_record,
                    census_url,
                    status_code,
                    response_payload,
                    fetch_error,
                    max_delay_seconds=None,
                    fallback_seconds=(
                        monolith_attr("REST_PAGINATION_COOLDOWN_FALLBACK_SECONDS")
                        if status_code != 429
                        else monolith_attr("SOURCE_TRANSIENT_RETRY_FALLBACK_SECONDS")
                    ),
                )
                if is_transient
                else None
            ),
        )
    try:
        exact_count = monolith_override(
            "validated_current_version_census_total", validated_current_version_census_total
        )(response_payload)
    except ValueError as exc:
        return CurrentVersionCensusFetch(count=None, error=str(exc))
    return CurrentVersionCensusFetch(count=exact_count)


def _current_version_census_error_result(
    model: type,
    proof_by_field: dict[str, Any],
    error: str,
    *,
    rows_processed: int,
    pages_processed: int,
    retryable: bool,
    retry_not_before: str | None = None,
    contract: CurrentVersionCensusContract | None = None,
) -> ResourceFetchResult:
    error_prefix = (
        monolith_override("CURRENT_VERSION_CENSUS_RETRYABLE_ERROR", CURRENT_VERSION_CENSUS_RETRYABLE_ERROR)
        if retryable
        else monolith_override("CURRENT_VERSION_CENSUS_BLOCKED_ERROR", CURRENT_VERSION_CENSUS_BLOCKED_ERROR)
    )
    return ResourceFetchResult(
        model=model,
        rows=[],
        rows_fetched=rows_processed,
        rows_written=0,
        pages_fetched=pages_processed,
        complete=False,
        row_limit_reached=False,
        page_limit_reached=False,
        hard_page_limit_reached=False,
        next_url_remaining=retryable,
        error=f"{error_prefix}:{error}",
        fetch_mode=monolith_override("_current_version_census_fetch_mode", _current_version_census_fetch_mode)(
            proof_by_field,
            contract=contract,
        ),
        retry_not_before=retry_not_before,
        fetch_diagnostic=proof_by_field,
    )


def _current_version_census_fetch_mode(
    proof_by_field: Mapping[str, Any] | None,
    *,
    contract: CurrentVersionCensusContract | None = None,
) -> str:
    return (
        monolith_override("SERVER_ISSUED_SUBSET_FETCH_MODE", SERVER_ISSUED_SUBSET_FETCH_MODE)
        if (contract is not None and contract.is_server_issued_subset_v3)
        or (
            isinstance(proof_by_field, Mapping)
            and proof_by_field.get("contract_version")
            == monolith_override("SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION)
        )
        else monolith_override("CURRENT_VERSION_CENSUS_FETCH_MODE", CURRENT_VERSION_CENSUS_FETCH_MODE)
    )


def _current_version_census_resume_proof(
    resume_state: PaginationResumeState,
    contract: CurrentVersionCensusContract,
    resource_type: str,
    start_url: str,
) -> dict[str, Any] | None:
    if not resume_state.completeness:
        has_pristine_checkpoint = bool(
            not resume_state.complete
            and resume_state.pages_processed == 0
            and resume_state.rows_processed == 0
            and resume_state.next_url == start_url
        )
        if not has_pristine_checkpoint:
            raise ValueError("provider_directory_current_version_census_checkpoint_pre_count_missing")
        return None
    persisted_pre_count = monolith_override(
        "current_version_census_persisted_pre_count", current_version_census_persisted_pre_count
    )(
        resume_state.completeness,
        contract,
        resource_type,
    )
    assert persisted_pre_count is not None
    if resume_state.rows_processed > persisted_pre_count:
        raise ValueError("provider_directory_current_version_census_checkpoint_rows_exceed_pre_count")
    if not resume_state.complete:
        return dict(resume_state.completeness)
    return monolith_override(
        "validated_current_version_census_completed_proof", validated_current_version_census_completed_proof
    )(
        resume_state.completeness,
        contract,
        resource_type,
        rows_processed=resume_state.rows_processed,
        pages_processed=resume_state.pages_processed,
    )


def _current_version_census_resume_error(
    model: type,
    resume_state: PaginationResumeState,
    contract: CurrentVersionCensusContract,
    error: ValueError,
) -> ResourceFetchResult:
    return monolith_override("_current_version_census_error_result", _current_version_census_error_result)(
        model,
        dict(resume_state.completeness),
        str(error),
        rows_processed=resume_state.rows_processed,
        pages_processed=resume_state.pages_processed,
        retryable=False,
        contract=contract,
    )


def _current_version_census_pre_count_error(
    model: type,
    resume_state: PaginationResumeState,
    contract: CurrentVersionCensusContract,
    census_fetch: CurrentVersionCensusFetch,
) -> ResourceFetchResult:
    return monolith_override("_current_version_census_error_result", _current_version_census_error_result)(
        model,
        {"strategy_version": contract.strategy_version, "verified": False},
        f"pre_census_{census_fetch.error or 'failed'}",
        rows_processed=resume_state.rows_processed,
        pages_processed=resume_state.pages_processed,
        retryable=census_fetch.transient,
        retry_not_before=census_fetch.retry_not_before,
        contract=contract,
    )


async def _current_version_census_candidate_parity_error(
    model: type,
    checkpoint_context: PaginationCheckpointContext,
    resource_type: str,
    resume_state: PaginationResumeState,
    resume_proof: dict[str, Any] | None,
    contract: CurrentVersionCensusContract,
    cancellation: Any,
) -> ResourceFetchResult | None:
    """Block a persisted attempt whose candidate is ahead of its cursor."""

    has_persisted_attempt = bool(
        resume_state.resumed
        or resume_state.complete
        or resume_state.pages_processed
        or resume_state.rows_processed
        or resume_state.completeness
    )
    if not has_persisted_attempt:
        return None
    await cancellation.check()
    candidate_row_count = await monolith_override(
        "_caresource_unique_candidate_count", _caresource_unique_candidate_count
    )(
        checkpoint_context,
        resource_type,
    )
    await cancellation.check()
    if candidate_row_count == resume_state.rows_processed:
        return None
    return monolith_override("_current_version_census_error_result", _current_version_census_error_result)(
        model,
        resume_proof or dict(resume_state.completeness),
        "provider_directory_current_version_census_candidate_checkpoint_mismatch",
        rows_processed=resume_state.rows_processed,
        pages_processed=resume_state.pages_processed,
        retryable=False,
        contract=contract,
    )


async def _create_current_version_pre_count_proof(
    source_record: dict[str, Any],
    resource_type: str,
    model: type,
    checkpoint_context: PaginationCheckpointContext,
    resume_state: PaginationResumeState,
    start_url: str,
    timeout: int,
    cancellation: Any,
) -> dict[str, Any] | ResourceFetchResult:
    """Persist the first advertised-count proof for a pristine reviewed root."""

    contract = monolith_override("current_version_census_contract", current_version_census_contract)(source_record)
    assert contract is not None
    await cancellation.check()
    census_fetch = await monolith_override("_fetch_current_version_census_count", _fetch_current_version_census_count)(
        source_record,
        start_url,
        timeout=timeout,
    )
    await cancellation.check()
    if census_fetch.count is None:
        return monolith_override("_current_version_census_pre_count_error", _current_version_census_pre_count_error)(
            model,
            resume_state,
            contract,
            census_fetch,
        )
    proof_by_field = monolith_override("current_version_census_initial_proof", current_version_census_initial_proof)(
        contract,
        resource_type,
        census_fetch.count,
        expected_page_count=monolith_override("_current_version_census_page_count", _current_version_census_page_count)(
            start_url
        ),
    )
    await cancellation.check()
    await monolith_attr("_save_pagination_checkpoint_completeness")(
        checkpoint_context,
        resource_type,
        proof_by_field,
    )
    return proof_by_field


async def _prepare_current_version_pre_census(
    source_record: dict[str, Any],
    resource_type: str,
    model: type,
    checkpoint_context: PaginationCheckpointContext,
    resume_state: PaginationResumeState,
    start_url: str,
    *,
    timeout: int,
    cancellation: Any,
) -> dict[str, Any] | ResourceFetchResult:
    """Load or persist the exact pre-count proof under cancellation fences."""
    contract = monolith_override("current_version_census_contract", current_version_census_contract)(source_record)
    assert contract is not None
    try:
        resume_proof = monolith_override("_current_version_census_resume_proof", _current_version_census_resume_proof)(
            resume_state,
            contract,
            resource_type,
            start_url,
        )
    except ValueError as exc:
        return monolith_override("_current_version_census_resume_error", _current_version_census_resume_error)(
            model,
            resume_state,
            contract,
            exc,
        )
    parity_error = await monolith_override(
        "_current_version_census_candidate_parity_error", _current_version_census_candidate_parity_error
    )(
        model,
        checkpoint_context,
        resource_type,
        resume_state,
        resume_proof,
        contract,
        cancellation,
    )
    if parity_error is not None:
        return parity_error
    if resume_proof is not None:
        return resume_proof
    return await monolith_override("_create_current_version_pre_count_proof", _create_current_version_pre_count_proof)(
        source_record,
        resource_type,
        model,
        checkpoint_context,
        resume_state,
        start_url,
        timeout,
        cancellation,
    )


async def _persist_current_version_post_count_failure(
    checkpoint_context: PaginationCheckpointContext,
    resource_type: str,
    terminal_state: CurrentVersionCensusTerminalState,
    post_census: CurrentVersionCensusFetch,
) -> CurrentVersionCensusOutcome:
    """Persist a retryable terminal observation without moving its cursor."""

    failed_proof_by_field = monolith_override(
        "current_version_census_terminal_attempt_proof", current_version_census_terminal_attempt_proof
    )(
        terminal_state.proof_by_field,
        pages_processed=terminal_state.pages_processed,
        processed_rows=terminal_state.rows_processed,
        expected_page_count=terminal_state.expected_page_count,
        terminal_page_entry_count=terminal_state.terminal_page_entry_count,
    )
    await monolith_attr("_save_pagination_checkpoint_completeness")(
        checkpoint_context,
        resource_type,
        failed_proof_by_field,
    )
    return CurrentVersionCensusOutcome(
        proof=failed_proof_by_field,
        error=f"post_census_{post_census.error or 'failed'}",
        retryable=post_census.transient,
        retry_not_before=post_census.retry_not_before,
    )


async def _persist_current_version_terminal_success(
    checkpoint_context: PaginationCheckpointContext,
    resource_type: str,
    terminal_state: CurrentVersionCensusTerminalState,
    post_count: int,
    cancellation: Any,
    persist_terminal_rows: Callable[[], Awaitable[None]],
) -> dict[str, Any]:
    """Atomically persist a terminal page and its resulting proof boundary."""

    try:
        async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
            monolith_override("db", db), schema=monolith_attr("_schema")()
        ):
            await persist_terminal_rows()
            await cancellation.check()
            unique_candidate_rows = await monolith_override(
                "_caresource_unique_candidate_count", _caresource_unique_candidate_count
            )(
                checkpoint_context,
                resource_type,
            )
            completed_proof_by_field = monolith_override(
                "current_version_census_completed_proof", current_version_census_completed_proof
            )(
                terminal_state.proof_by_field,
                post_count=post_count,
                processed_rows=terminal_state.rows_processed,
                unique_candidate_rows=unique_candidate_rows,
                pages_processed=terminal_state.pages_processed,
                expected_page_count=terminal_state.expected_page_count,
                terminal_page_entry_count=(terminal_state.terminal_page_entry_count),
            )
            await cancellation.check()
            if completed_proof_by_field.get("verified") is not True:
                raise _CurrentVersionCensusTerminalProofRejected(completed_proof_by_field)
            await monolith_attr("_save_pagination_checkpoint")(
                checkpoint_context,
                resource_type,
                next_url=None,
                pages_processed=terminal_state.pages_processed,
                rows_processed=terminal_state.rows_processed,
                recent_url_hashes=list(terminal_state.recent_url_hashes),
                completeness=completed_proof_by_field,
            )
    except _CurrentVersionCensusTerminalProofRejected as rejected:
        await monolith_attr("_save_pagination_checkpoint_completeness")(
            checkpoint_context,
            resource_type,
            rejected.proof_by_field,
        )
        return rejected.proof_by_field
    return completed_proof_by_field


async def _finish_current_version_census(
    source_record: dict[str, Any],
    resource_type: str,
    checkpoint_context: PaginationCheckpointContext,
    terminal_state: CurrentVersionCensusTerminalState,
    cancellation: Any,
    persist_terminal_rows: Callable[[], Awaitable[None]],
) -> CurrentVersionCensusOutcome:
    """Post-count one terminal window and retain only an exact proof."""

    await cancellation.check()
    post_census = await monolith_override("_fetch_current_version_census_count", _fetch_current_version_census_count)(
        source_record,
        terminal_state.start_url,
        timeout=terminal_state.timeout_seconds,
    )
    await cancellation.check()
    if post_census.count is None:
        return await monolith_override(
            "_persist_current_version_post_count_failure", _persist_current_version_post_count_failure
        )(
            checkpoint_context,
            resource_type,
            terminal_state,
            post_census,
        )
    completed_proof_by_field = await monolith_override(
        "_persist_current_version_terminal_success", _persist_current_version_terminal_success
    )(
        checkpoint_context,
        resource_type,
        terminal_state,
        post_census.count,
        cancellation,
        persist_terminal_rows,
    )
    return CurrentVersionCensusOutcome(
        proof=completed_proof_by_field,
        error=monolith_attr("_clean_text")(completed_proof_by_field.get("failure")),
    )
