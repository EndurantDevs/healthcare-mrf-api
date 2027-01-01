# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Control-plane import admission, scope conflict checks, and run creation."""

from __future__ import annotations

from typing import Any

from sqlalchemy import insert, or_, select, text
from sqlalchemy.exc import IntegrityError

from api import control_overlay_admission as overlay_admission
from api.control_plan_pricing_em_attribution import validate_em_attribution_params
from api.control_ptg_candidate_audit import (
    is_parallel_ptg_candidate_audit_allowed,
    wave_fenced_importer_conflict,
)
from process import plan_pricing_admission as pricing_admission
from process.plan_pricing_control import DELIVERY_FIELD, initial_delivery, require_pricing_replay
from process.plan_pricing_control_transaction import admit_pricing_request
from process.provider_directory_fhir_census_contract import (
    is_retained_pagination_reset_allowed,
    require_retained_pagination_reset_policy,
    retained_pagination_ancestor_ids,
    retained_pagination_retry_parent,
)
from process.provider_directory_refresh_preset import apply_provider_directory_refresh_preset
from process.provider_directory_validated_publication_contract import validated_publication_candidate_from_params
from process.ptg_frozen_control import normalize_protected_rate_params
from process.ptg_parts.cigna_toc_dispatch import validated_collection_dispatch
from process.ptg_parts.frozen_rate_binding import protected_frozen_tuple_presence
from process.ptg_parts.ptg_wave_admission_fence import PTG_WAVE_FENCED_IMPORTERS
from process.ptg_singleton_direct_control import protected_singleton_direct_presence


def _imports_facade():
    import api.control_imports as facade

    return facade


async def _idempotent_import_run(
    importer: str,
    idempotency_key: str,
    *,
    params: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    imports = _imports_facade()
    import_run_model = imports.ImportRun
    if importer == "code-sets":
        published = await imports.db.execute(
            select(import_run_model)
            .where(
                import_run_model.importer == importer,
                import_run_model.idempotency_key == idempotency_key,
                or_(
                    import_run_model.status.in_(imports.ACTIVE_STATUSES),
                    import_run_model.metrics["code_sets_mutable_publication"].as_string().is_not(None),
                ),
            )
            .limit(1)
        )
        existing = published.scalar_one_or_none()
        return imports.normalize_run(existing) if existing is not None else None
    if importer == "massachusetts-borim-profile":
        existing = await imports.find_importer_run_by_idempotency_key(importer, idempotency_key)
        if (params or {}).get("reprocess_from") is not None or ((existing or {}).get("params") or {}).get(
            "reprocess_from"
        ) is not None:
            return existing
    if importer in imports.ALL_STATUS_IDEMPOTENCY_IMPORTERS:
        existing = await imports.find_importer_run_by_idempotency_key(importer, idempotency_key)
        imports._validate_registry_cms_source_params(importer, params, existing)
        return existing
    existing = await imports.find_active_run_by_idempotency_key(importer, idempotency_key)
    if existing:
        await imports.recheck_collection_replay(params or {}, existing)
    return existing


def _validate_registry_cms_source_params(
    importer: str,
    params: Any,
    existing: dict[str, Any] | None = None,
) -> None:
    """Reject event/configuration overrides before durable admission or queue access."""
    if importer == "registry-publication-worker":
        from process.registry_publication_worker import validate_membership_refresh_worker_params

        validate_membership_refresh_worker_params(params)
        if existing is not None:
            validate_membership_refresh_worker_params(existing.get("params"))
            if existing.get("importer") != importer or existing.get("params") != params:
                raise ValueError("registry_membership_refresh_worker_identity_mismatch")

    if importer == "registry-fhir-catalog-sync":
        from process.registry_fhir_catalog_worker import validate_fhir_catalog_sync_params

        validate_fhir_catalog_sync_params(params)
        if existing is not None and (existing.get("importer") != importer or existing.get("params") != params):
            raise ValueError("registry_fhir_catalog_sync_parameters_invalid")
    if importer == "registry-source-check":
        from process.registry_source_check import validate_registry_source_check_scope

        validate_registry_source_check_scope(params)
        if existing is not None and (existing.get("importer") != importer or existing.get("params") != params):
            raise ValueError("registry_source_check_scope_mismatch")
    if importer == "registry-ptg-source-worker":
        from process.registry_ptg_source_worker import validate_registry_ptg_source_event

        validate_registry_ptg_source_event(params)
        if existing is not None:
            previous = existing.get("params")
            validate_registry_ptg_source_event(previous)
            if existing.get("importer") != importer or previous != params:
                raise ValueError("registry_ptg_source_event_identity_mismatch")
    if importer == "registry-aca-source-worker":
        from process.registry_aca_source_worker import validate_registry_aca_source_event

        validate_registry_aca_source_event(params)
        if existing is not None:
            previous = existing.get("params")
            validate_registry_aca_source_event(previous)
            if existing.get("importer") != importer or previous != params:
                raise ValueError("registry_aca_source_event_identity_mismatch")
    if importer == "registry-cms-source-worker":
        from process.registry_cms_source_worker import validate_registry_cms_source_event

        validate_registry_cms_source_event(params)
        if existing is not None:
            previous_params = existing.get("params")
            validate_registry_cms_source_event(previous_params)
            if existing.get("importer") != importer or previous_params != params:
                raise ValueError("registry_cms_source_event_identity_mismatch")


def _validate_massachusetts_request(
    importer: str,
    params: Any,
    existing: dict[str, Any] | None = None,
) -> None:
    """Do not silently substitute another acquisition mode for a MA request."""
    if importer != "massachusetts-borim-profile":
        return
    from process.massachusetts_profile import validate_request_parameters

    scope = validate_request_parameters(params)
    if existing is not None and scope != validate_request_parameters(existing.get("params") or {}):
        raise ValueError("massachusetts_profile_existing_request_mismatch")


def _normalize_connection_run(connection_row: Any) -> dict[str, Any]:
    imports = _imports_facade()
    mapping = getattr(connection_row, "_mapping", None)
    return imports.normalize_run(dict(mapping) if mapping is not None else connection_row)


async def _active_idempotency_run(
    connection: Any,
    importer: str,
    idempotency_key: str,
) -> dict[str, Any] | None:
    imports = _imports_facade()
    import_run_model = imports.ImportRun
    statement = (
        select(import_run_model.__table__)
        .where(import_run_model.importer == importer)
        .where(import_run_model.idempotency_key == idempotency_key)
        .where(import_run_model.status.in_(imports.ACTIVE_STATUSES))
        .limit(1)
    )
    active_rows = await connection.all(statement)
    return _normalize_connection_run(active_rows[0]) if active_rows else None


async def _active_ptg_source_file_replay(
    connection: Any,
    source_file_import_id: str,
) -> dict[str, Any] | None:
    """Return an active ordinary PTG run for an immutable source replay."""
    imports = _imports_facade()
    import_run_model = imports.ImportRun
    statement = (
        select(import_run_model.__table__)
        .where(import_run_model.importer == "ptg")
        .where(import_run_model.source_file_import_id == source_file_import_id)
        .where(import_run_model.status.in_(imports.ACTIVE_STATUSES))
        .order_by(import_run_model.created_at.asc())
        .limit(2)
    )
    active_rows = await connection.all(statement)
    for active_row in active_rows:
        active_run = _normalize_connection_run(active_row)
        if not await imports.is_ptg_wave_owned_run(
            connection,
            str(active_run.get("run_id") or ""),
        ):
            return active_run
    return None


async def _provider_directory_retry_child(connection: Any, retry_of_run_id: str) -> dict[str, Any] | None:
    imports = _imports_facade()
    import_run_model = imports.ImportRun
    statement = (
        select(import_run_model.__table__)
        .where(import_run_model.importer == "provider-directory-fhir")
        .where(import_run_model.retry_of_run_id == retry_of_run_id)
        .limit(1)
    )
    child_rows = await connection.all(statement)
    return _normalize_connection_run(child_rows[0]) if child_rows else None


async def _require_provider_directory_retained_reset_policy(connection: Any, import_row: dict[str, Any]) -> None:
    """Keep direct retry creation from weakening a retained ancestor's policy."""
    imports = _imports_facade()
    import_run_model = imports.ImportRun
    ancestors = retained_pagination_ancestor_ids(import_row)
    if not ancestors:
        return
    ancestor_rows = await connection.all(
        select(import_run_model.__table__)
        .where(import_run_model.importer == "provider-directory-fhir")
        .where(import_run_model.run_id.in_(ancestors))
    )
    retained_runs = [_normalize_connection_run(ancestor_row) for ancestor_row in ancestor_rows]
    require_retained_pagination_reset_policy(import_row["params"], ancestors, retained_runs)


async def _active_importer_runs(connection: Any, importer: str) -> list[dict[str, Any]]:
    imports = _imports_facade()
    import_run_model = imports.ImportRun
    statement = (
        select(import_run_model.__table__)
        .where(import_run_model.importer == importer)
        .where(import_run_model.status.in_(imports.ACTIVE_STATUSES))
        .order_by(import_run_model.created_at.asc())
    )
    active_rows = await connection.all(statement)
    return [_normalize_connection_run(active_row) for active_row in active_rows]


def _canonical_provider_directory_endpoint_scope(raw_endpoint: Any) -> str | None:
    from urllib.parse import urlsplit

    raw_scope = str(raw_endpoint or "").strip().rstrip("/")
    if not raw_scope:
        return None
    parsed_scope = urlsplit(raw_scope)
    if (
        parsed_scope.scheme != "https"
        or not parsed_scope.netloc
        or parsed_scope.username
        or parsed_scope.password
        or parsed_scope.query
        or parsed_scope.fragment
    ):
        return None
    canonical_scope = f"https://{parsed_scope.netloc.lower()}{parsed_scope.path.rstrip('/')}"
    return canonical_scope if raw_scope == canonical_scope else None


def _provider_directory_acquisition_scope(
    params: dict[str, Any],
    metrics: dict[str, Any] | None = None,
) -> tuple[frozenset[str], str] | None:
    imports = _imports_facade()
    if params.get("import_resources") is not True:
        return None
    exclusive_flags = (
        "stale_cleanup",
        "publish_artifacts",
        "publish_after_acquisition",
        "publish_corroboration",
    )
    if any(params.get(flag_name) is not False for flag_name in exclusive_flags):
        return None
    incompatible_modes = (
        "canonical_backfill_only",
        "contact_backfill_only",
        "publish_artifacts_only",
        "seed_only",
    )
    if any(params.get(flag_name) for flag_name in incompatible_modes):
        return None
    try:
        source_concurrency = int(params.get("source_concurrency") or 1)
    except TypeError, ValueError:
        return None
    if source_concurrency != 1:
        return None
    source_ids = imports._provider_directory_source_ids(params.get("source_ids"))
    if source_ids is None:
        return None
    raw_endpoint_scope = str(params.get("provider_directory_endpoint_scope") or "").strip()
    endpoint_scopes: set[str] = set()
    if raw_endpoint_scope:
        endpoint_scope = imports._canonical_provider_directory_endpoint_scope(raw_endpoint_scope)
        if endpoint_scope is None:
            return None
        endpoint_scopes.add(endpoint_scope)
    else:
        active_groups = (metrics or {}).get("active_source_groups")
        if isinstance(active_groups, list):
            for active_group in active_groups:
                if not isinstance(active_group, dict) or not active_group.get("api_base"):
                    continue
                endpoint_scope = imports._canonical_provider_directory_endpoint_scope(active_group["api_base"])
                if endpoint_scope is None:
                    return None
                endpoint_scopes.add(endpoint_scope)
    if len(endpoint_scopes) != 1:
        return None
    return source_ids, endpoint_scopes.pop()


def _provider_directory_source_ids(source_values: Any) -> frozenset[str] | None:
    if not isinstance(source_values, list) or not source_values:
        return None
    if any(not isinstance(source_id, str) or not source_id.strip() for source_id in source_values):
        return None
    source_ids = frozenset(source_id.strip() for source_id in source_values)
    return source_ids if len(source_ids) == len(source_values) else None


def _provider_directory_artifact_scope(params: dict[str, Any]) -> frozenset[str] | None:
    imports = _imports_facade()
    if params.get("publish_artifacts_only") is not True:
        return None
    incompatible_flags = (
        "import_resources",
        "canonical_backfill_only",
        "contact_backfill_only",
        "refresh_preset",
        "seed_only",
        "stale_cleanup",
        "publish_after_acquisition",
        "publish_artifacts",
        "full_address_artifact_rebuild",
    )
    if any(params.get(flag_name) for flag_name in incompatible_flags):
        return None
    return imports._provider_directory_source_ids(params.get("source_ids"))


def _provider_directory_relation_artifact_targets(
    params: dict[str, Any],
) -> frozenset[str] | None:
    """Return exact source-local relation targets or fail closed."""
    imports = _imports_facade()
    publish_corroboration = params.get("publish_corroboration")
    if publish_corroboration is not None and publish_corroboration is not False:
        return None
    raw_targets = params.get("publish_artifacts_targets")
    if not isinstance(raw_targets, str):
        return None
    target_values = [entry.strip() for entry in raw_targets.split(",")]
    if not target_values or any(not entry for entry in target_values) or len(target_values) != len(set(target_values)):
        return None
    relation_targets = frozenset(target_values)
    if not relation_targets.issubset(imports._PROVIDER_DIRECTORY_RELATION_ARTIFACT_TARGETS):
        return None
    return relation_targets


def _provider_directory_seed_scope(params: dict[str, Any]) -> frozenset[str] | None:
    """Return exact source IDs for a metadata-only, non-cleanup seed run."""
    imports = _imports_facade()
    if params.get("seed_only") is not True:
        return None
    incompatible_flags = (
        "import_resources",
        "canonical_backfill_only",
        "contact_backfill_only",
        "dataset_rehydrate_only",
        "publish_artifacts_only",
        "publish_artifacts",
        "publish_after_acquisition",
        "publish_corroboration",
        "full_refresh",
        "stale_cleanup",
        "refresh_preset",
        "preset",
    )
    if any(params.get(flag_name) for flag_name in incompatible_flags):
        return None
    return imports._provider_directory_source_ids(params.get("source_ids"))


def _provider_directory_operation(
    params: dict[str, Any],
    metrics: dict[str, Any] | None = None,
) -> tuple[str, frozenset[str], str | None]:
    imports = _imports_facade()
    from api.provider_directory_sources import delta_directory_operation
    from process.provider_directory_profile_fast_builder import ordinary_rebuild_or_rekey_operation
    from process.provider_directory_serving_recovery import is_recovery_request

    if (delta_operation := delta_directory_operation(params, imports._is_current_version_census_control)) is not None:
        return delta_operation
    if is_recovery_request("provider-directory-fhir", params):
        recovery_sources = imports._provider_directory_source_ids(params["source_ids"]) or frozenset()
        return imports._PROVIDER_DIRECTORY_SCOPED_ARTIFACT, recovery_sources, None
    if (
        ordinary_op := ordinary_rebuild_or_rekey_operation(params, imports._PROVIDER_DIRECTORY_SCOPED_ARTIFACT)
    ) is not None:
        return ordinary_op
    if imports._is_current_version_census_control(params):
        return imports._PROVIDER_DIRECTORY_EXCLUSIVE, frozenset(), None
    if any(
        field_name in params
        for field_name in (
            "provider_directory_profile_contract_id",
            "provider_directory_profile_generation",
            "provider_directory_profile_selection_attestation",
        )
    ):
        try:
            imports.validated_profile_execution(params)
        except imports.ProviderDirectoryProfileSelectionError:
            return imports._PROVIDER_DIRECTORY_EXCLUSIVE, frozenset(), None
        return imports._PROVIDER_DIRECTORY_GLOBAL_PROFILE, frozenset(), None
    acquisition_scope = imports._provider_directory_acquisition_scope(params, metrics)
    if acquisition_scope is not None:
        source_ids, endpoint_scope = acquisition_scope
        return imports._PROVIDER_DIRECTORY_ACQUISITION, source_ids, endpoint_scope
    artifact_source_ids = imports._provider_directory_artifact_scope(params)
    if artifact_source_ids is not None:
        if _provider_directory_relation_artifact_targets(params) is not None:
            return (
                imports._PROVIDER_DIRECTORY_SCOPED_RELATION_ARTIFACT,
                artifact_source_ids,
                None,
            )
        return imports._PROVIDER_DIRECTORY_SCOPED_ARTIFACT, artifact_source_ids, None
    seed_source_ids = _provider_directory_seed_scope(params)
    if seed_source_ids is not None:
        return imports._PROVIDER_DIRECTORY_SCOPED_SEED, seed_source_ids, None
    return imports._PROVIDER_DIRECTORY_EXCLUSIVE, frozenset(), None


def _is_current_version_census_control(params: dict[str, Any]) -> bool:
    imports = _imports_facade()
    raw_strategy = params.get("provider_directory_acquisition_strategy")
    strategies = {
        imports._PROVIDER_DIRECTORY_CURRENT_VERSION_CENSUS_STRATEGY,
        imports._PROVIDER_DIRECTORY_SERVER_ISSUED_SUBSET_STRATEGY,
    }
    return raw_strategy in strategies or (isinstance(raw_strategy, str) and raw_strategy.strip() in strategies)


def _reject_control_current_version_census(
    importer: str,
    params: dict[str, Any],
) -> None:
    """Keep the current-version census on its reviewed CLI path."""
    imports = _imports_facade()
    raw_cutoff = params.get("provider_directory_census_cutoff")
    if importer == "provider-directory-fhir" and (
        imports._is_current_version_census_control(params) or raw_cutoff not in (None, "")
    ):
        raise ValueError("provider_directory_current_version_census_control_api_disabled")


_has_provider_directory_operation_conflict = overlay_admission.has_provider_directory_operation_conflict
_provider_directory_max_active = overlay_admission.provider_directory_max_active


def _provider_directory_blocking_run(
    params: dict[str, Any],
    active_runs: list[dict[str, Any]],
) -> dict[str, Any] | None:
    """Return the first active run that conflicts with the requested operation."""
    imports = _imports_facade()
    return overlay_admission.provider_directory_blocking_run(
        params,
        active_runs,
        classify_operation=imports._provider_directory_operation,
        max_active=imports._provider_directory_max_active,
    )


def _can_replace_address_overlay(params: Any) -> bool:
    imports = _imports_facade()
    return overlay_admission.can_replace_address_overlay(params, imports._provider_directory_operation)


def _first_live_run(active_runs: list[dict[str, Any]]) -> dict[str, Any] | None:
    imports = _imports_facade()
    return overlay_admission.first_live_run(
        active_runs,
        oldest_heartbeat=imports.utc_now() - imports._OVERLAY_BLOCKER_STALE_AFTER,
        parse_timestamp=imports._required_reconciliation_timestamp,
    )


def _is_parallel_active_importer_run_allowed(
    importer: str,
    request_payload_map: dict[str, Any],
    idempotency_key: str | None,
) -> bool:
    imports = _imports_facade()
    if imports.factor_admission.is_factor_build(importer, request_payload_map.get("params")):
        # The final serializable transaction checks the release slot.
        return True
    if importer == "ptg-candidate-audit":
        return is_parallel_ptg_candidate_audit_allowed(request_payload_map, idempotency_key)
    if importer != "ptg":
        return False
    source_file_import_id = str(request_payload_map.get("source_file_import_id") or "").strip()
    return bool(source_file_import_id and idempotency_key)


def _hospital_price_scope(params: Any) -> frozenset[str] | None:
    """Return selected hospital IDs, or None for an all/unknown scope."""
    if not isinstance(params, dict) or params.get("all_hospitals") is True:
        return None
    hospital_id = str(params.get("hospital_id") or "").strip()
    if hospital_id:
        return frozenset({hospital_id})
    hospital_ids = params.get("hospital_ids")
    if not isinstance(hospital_ids, list):
        return None
    selected_ids = frozenset(str(selected_id).strip() for selected_id in hospital_ids if str(selected_id).strip())
    return selected_ids or None


def _hospital_price_blocking_run(
    params: dict[str, Any],
    active_runs: list[dict[str, Any]],
) -> dict[str, Any] | None:
    requested_scope = _hospital_price_scope(params)
    for active_run in active_runs:
        active_scope = _hospital_price_scope(active_run.get("params"))
        if requested_scope is None or active_scope is None or not requested_scope.isdisjoint(active_scope):
            return active_run
    return None


def _is_exact_hospital_price_replay(
    import_row: dict[str, Any],
    active_run: dict[str, Any],
) -> bool:
    requested_params = import_row.get("params")
    active_params = active_run.get("params")
    if (
        active_run.get("importer") != "hospital-prices"
        or not isinstance(requested_params, dict)
        or not isinstance(active_params, dict)
    ):
        return False
    if requested_params.get("all_hospitals") is True:
        return active_params.get("all_hospitals") is True
    requested_scope = _hospital_price_scope(requested_params)
    return requested_scope is not None and requested_scope == _hospital_price_scope(active_params)


def _validate_provider_directory_profile_execution_params(
    importer: str,
    params: dict[str, Any],
) -> None:
    """Reject malformed proof-bearing Provider Directory work before admission."""
    imports = _imports_facade()
    from api.provider_directory_control_params import validate_provider_directory_params

    validate_provider_directory_params(importer, params, profile_validator=imports.validated_profile_execution)


def _validate_hospital_price_admission(params: dict[str, Any]) -> dict[str, Any]:
    imports = _imports_facade()
    hospitals = imports.selected_hospital_hpt_registry(params)
    imports.configured_resource_limits(
        imports.hospital_price_artifact_store(),
        len(imports.locator_groups(hospitals)),
    )
    if params.get("all_hospitals") is True:
        return dict(params)
    return {
        **{name: param_value for name, param_value in params.items() if name not in {"hospital_id", "hospital_ids"}},
        "hospital_ids": [hospital["hospital_id"] for hospital in hospitals],
    }


async def _validate_hospital_price_params(importer: str, params: dict[str, Any]) -> dict[str, Any] | None:
    imports = _imports_facade()
    if importer != "hospital-prices":
        return None
    try:
        return await imports.asyncio.to_thread(imports._validate_hospital_price_admission, params)
    except ValueError as exc:
        raise ValueError(str(exc)) from exc


async def _admit_provider_directory_run(import_row: dict[str, Any]) -> dict[str, Any] | None:
    imports = _imports_facade()
    async with imports.db.acquire() as connection:
        await connection.scalar(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:lock_key, 0))"),
            lock_key=imports._PROVIDER_DIRECTORY_ADMISSION_LOCK_KEY,
        )
        retry_of_run_id = import_row.get("retry_of_run_id")
        if retry_of_run_id:
            retry_child = await imports._provider_directory_retry_child(connection, str(retry_of_run_id))
            if retry_child:
                return retry_child
        idempotency_key = import_row.get("idempotency_key")
        if idempotency_key:
            active_run = await imports._active_idempotency_run(
                connection,
                "provider-directory-fhir",
                str(idempotency_key),
            )
            if active_run:
                return active_run
        await _require_provider_directory_retained_reset_policy(connection, import_row)
        active_runs = await imports._active_importer_runs(connection, "provider-directory-fhir")
        blocking_run = imports._provider_directory_blocking_run(import_row["params"], active_runs)
        if blocking_run is None and _can_replace_address_overlay(import_row["params"]):
            blocking_run = _first_live_run(
                await imports._active_importer_runs(connection, imports._ENTITY_ADDRESS_IMPORTER)
            )
        if blocking_run:
            return blocking_run
        await connection.status(insert(imports.ImportRun).values(**import_row))
    return None


async def _admit_entity_address_run(import_row: dict[str, Any]) -> dict[str, Any] | None:
    imports = _imports_facade()
    return await overlay_admission.admit_entity_address_run(
        import_row,
        database=imports.db,
        lock_key=imports._PROVIDER_DIRECTORY_ADMISSION_LOCK_KEY,
        active_importer_runs=imports._active_importer_runs,
        classify_operation=imports._provider_directory_operation,
        oldest_heartbeat=imports.utc_now() - imports._OVERLAY_BLOCKER_STALE_AFTER,
        parse_timestamp=imports._required_reconciliation_timestamp,
    )


async def _admit_hospital_price_run(
    import_row: dict[str, Any],
) -> dict[str, Any] | None:
    """Atomically compare hospital scope and insert an independent run."""
    imports = _imports_facade()
    async with imports.db.acquire() as connection:
        hospital_ids = _hospital_price_scope(import_row["params"])
        use_per_hospital_locks = (
            hospital_ids is not None and len(hospital_ids) <= imports._MAX_PER_HOSPITAL_ADMISSION_LOCKS
        )
        await connection.scalar(
            text(
                "SELECT pg_advisory_xact_lock"
                f"{'_shared' if use_per_hospital_locks else ''}"
                "(hashtextextended(:lock_key, 0))"
            ),
            lock_key=imports._HOSPITAL_PRICE_ADMISSION_LOCK_KEY,
        )
        if use_per_hospital_locks and hospital_ids is not None:
            for hospital_id in sorted(hospital_ids):
                await connection.scalar(
                    text("SELECT pg_advisory_xact_lock(hashtextextended(:lock_key, 0))"),
                    lock_key=f"{imports._HOSPITAL_PRICE_ADMISSION_LOCK_KEY}:{hospital_id}",
                )
        idempotency_key = import_row.get("idempotency_key")
        if idempotency_key:
            active_run = await imports._active_idempotency_run(
                connection,
                "hospital-prices",
                str(idempotency_key),
            )
            if active_run:
                if imports._is_exact_hospital_price_replay(import_row, active_run):
                    return active_run
                raise ValueError("hospital-price idempotency key belongs to a different import request")
        active_runs = await imports._active_importer_runs(connection, "hospital-prices")
        blocking_run = imports._hospital_price_blocking_run(import_row["params"], active_runs)
        if blocking_run:
            return blocking_run
        await connection.status(insert(imports.ImportRun).values(**import_row))
    return None


async def _admit_ptg_source_file_run(
    import_row: dict[str, Any],
) -> dict[str, Any] | None:
    """Bind immutable input and insert control lifecycle state atomically."""
    imports = _imports_facade()
    async with imports.db.acquire() as connection:
        source_file_import_id = imports.source_file_import_id_from_payload(
            import_row,
            required=True,
        )
        if not source_file_import_id:
            raise ValueError("source_file_import_id is required")
        await imports.require_source_attempt_capabilities(
            connection,
            require_attempt_authority=False,
        )
        await imports.guard_source_attempt(
            connection,
            source_file_import_id=source_file_import_id,
        )
        await imports.acquire_ptg_admission_lock(connection)
        idempotency_key = import_row.get("idempotency_key")
        source_replay = await imports._locked_ptg_source_replay(
            connection,
            import_row,
            source_file_import_id=source_file_import_id,
        )
        if source_replay:
            return source_replay
        # A binding-verified ordinary replay above is read-only. All new work
        # must clear the exact-wave capacity fence before it can insert a
        # frozen binding.
        await imports.require_no_capacity_owning_wave(connection)
        await imports.recheck_collection_attempt(connection, import_row["params"], source_file_import_id)
        await imports.insert_or_compare_frozen_binding(
            connection,
            import_row["params"],
        )
        if not imports._is_parallel_active_importer_run_allowed(
            "ptg",
            import_row,
            (str(idempotency_key) if idempotency_key is not None else None),
        ):
            active_runs = await imports._active_importer_runs(connection, "ptg")
            if active_runs:
                await imports.recheck_collection_replay(import_row["params"], active_runs[0], connection=connection)
                return active_runs[0]
        await connection.status(insert(imports.ImportRun).values(**import_row))
        await imports.record_source_attempt_event(
            connection,
            source_file_import_id=source_file_import_id,
            event_kind=("retry_admitted" if import_row.get("retry_of_run_id") else "start_admitted"),
            outer_run=import_row,
        )
    return None


async def _wave_fenced_importer_conflict(
    connection: Any,
    import_row: dict[str, Any],
    *,
    importer_name: str,
    idempotency_str: str | None,
) -> dict[str, Any] | None:
    """Return an active conflicting run for one wave-fenced importer request."""
    imports = _imports_facade()
    return await wave_fenced_importer_conflict(
        connection,
        import_row,
        importer_name=importer_name,
        idempotency_str=idempotency_str,
        allow_parallel=imports._is_parallel_active_importer_run_allowed,
        list_active_runs=imports._active_importer_runs,
        find_earliest_active=imports.find_earliest_active_run_by_importer,
        recheck_replay=imports.recheck_collection_replay,
    )


async def _admit_wave_fenced_import_run(
    import_row: dict[str, Any],
) -> dict[str, Any] | None:
    """Serialize ordinary PTG-family admission against an exact-wave owner."""
    imports = _imports_facade()
    async with imports.db.acquire() as connection:
        await imports.acquire_ptg_admission_lock(connection)
        await imports.require_no_capacity_owning_wave(connection)
        idempotency_key = import_row.get("idempotency_key")
        importer_name = str(import_row["importer"])
        request_params = import_row.get("params") or {}
        if idempotency_key:
            existing = await imports.find_active_run_by_idempotency_key(importer_name, str(idempotency_key))
            if existing:
                await imports.recheck_collection_replay(request_params, existing, connection=connection)
                return existing
            active_run = await imports._active_idempotency_run(connection, importer_name, str(idempotency_key))
            if active_run:
                await imports.recheck_collection_replay(request_params, active_run, connection=connection)
                return active_run
        conflict_run = await _wave_fenced_importer_conflict(
            connection,
            import_row,
            importer_name=importer_name,
            idempotency_str=(str(idempotency_key) if idempotency_key else None),
        )
        if conflict_run is not None:
            return conflict_run
        if importer_name == "ptg":
            await imports.recheck_collection_attempt(connection, request_params, request_params.get("import_id"))
        await connection.status(insert(imports.ImportRun).values(**import_row))
    return None


async def _admit_npi_import_run(
    import_row: dict[str, Any],
) -> dict[str, Any] | None:
    """Serialize NPI admission so only one active run can reach its worker."""
    imports = _imports_facade()
    async with imports.db.acquire() as connection:
        await connection.scalar(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:lock_key, 0))"),
            lock_key=imports._NPI_ADMISSION_LOCK_KEY,
        )
        idempotency_key = import_row.get("idempotency_key")
        if idempotency_key:
            active_run = await imports._active_idempotency_run(
                connection,
                "npi",
                str(idempotency_key),
            )
            if active_run:
                return active_run
        active_runs = await imports._active_importer_runs(connection, "npi")
        if active_runs:
            return active_runs[0]
        await connection.status(insert(imports.ImportRun).values(**import_row))
    return None


async def _admit_massachusetts_import_run(import_row: dict[str, Any]) -> dict[str, Any] | None:
    """Keep retained keys bound to their original mode across terminal races."""
    imports = _imports_facade()
    import_run_model = imports.ImportRun
    importer = "massachusetts-borim-profile"
    params = import_row["params"]
    async with imports.db.acquire() as connection:
        await connection.scalar(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:lock_key, 0))"),
            lock_key=f"{import_run_model.__table__.schema}.{importer}.admission",
        )
        if import_row.get("idempotency_key"):
            owners = await connection.all(
                select(import_run_model.__table__).where(
                    import_run_model.importer == importer,
                    import_run_model.idempotency_key == import_row["idempotency_key"],
                )
            )
            for owner in owners:
                existing = _normalize_connection_run(owner)
                if (
                    params.get("reprocess_from") is not None
                    or (existing.get("params") or {}).get("reprocess_from") is not None
                    or existing["status"] in imports.ACTIVE_STATUSES
                ):
                    imports._validate_massachusetts_request(importer, params, existing)
                    return existing
        active_runs = await imports._active_importer_runs(connection, importer)
        if active_runs:
            imports._validate_massachusetts_request(importer, params, active_runs[0])
            return active_runs[0]
        await connection.status(insert(import_run_model).values(**import_row))
    return None


async def _admit_import_row(
    importer: str,
    import_run_values_by_name: dict[str, Any],
    *,
    is_ptg_source_file_admission: bool,
) -> dict[str, Any] | None:
    imports = _imports_facade()
    if importer == "provider-directory-fhir":
        return await imports._admit_provider_directory_run(import_run_values_by_name)
    if importer == "hospital-prices":
        return await _admit_hospital_price_run(import_run_values_by_name)
    if is_ptg_source_file_admission:
        return await imports._admit_ptg_source_file_run(import_run_values_by_name)
    if importer in PTG_WAVE_FENCED_IMPORTERS:
        return await imports._admit_wave_fenced_import_run(import_run_values_by_name)
    if importer == "npi":
        return await imports._admit_npi_import_run(import_run_values_by_name)
    if importer == "massachusetts-borim-profile":
        return await imports._admit_massachusetts_import_run(import_run_values_by_name)
    pricing_admission.require_pricing_admission(import_run_values_by_name)
    if importer == "plan-pricing-projection":
        return await imports.factor_admission.admit_projection_build(import_run_values_by_name, imports.ACTIVE_STATUSES)
    if importer == imports._ENTITY_ADDRESS_IMPORTER:
        return await _admit_entity_address_run(import_run_values_by_name)
    await imports.db.execute(insert(imports.ImportRun).values(**import_run_values_by_name))
    return None


async def _import_replay_response(run: dict[str, Any], request: dict[str, Any]) -> tuple[dict[str, Any], bool]:
    """Only an exact pricing replay may deliver a pending release's job."""
    imports = _imports_facade()
    current = imports.normalize_run(run)
    if request.get("idempotency_key") and request["idempotency_key"] == current.get("idempotency_key"):
        await imports.factor_admission.require_live_factor_replay(current)
        return await imports.factor_admission.deliver_pending_factor_run(current), False
    return current, False


async def _prepare_effective_import_params(
    importer: str,
    request_payload_map: dict[str, Any],
) -> dict[str, Any]:
    imports = _imports_facade()
    raw_params = request_payload_map.get("params")
    imports._validate_massachusetts_request(importer, raw_params if raw_params is not None else {})
    imports._validate_registry_cms_source_params(importer, raw_params)
    raw_params_by_name = raw_params if isinstance(raw_params, dict) else {}
    await imports.mrf_acquisition.require_acquisition(
        dict(request_payload_map, importer=importer, params=raw_params_by_name)
    )
    from process.provider_directory_serving_recovery import is_recovery_request

    is_recovery_request(importer, raw_params_by_name)
    if importer != "provider-directory-fhir" and any(
        name in raw_params_by_name
        for name in (
            "cms_npd_retained_operation",
            "cms_npd_retained_vector_sha256",
            "cms_npd_retained_receipt_sha256",
        )
    ):
        raise ValueError("cms_npd_retained_requires_provider_directory_importer")
    effective_params_by_name = (
        apply_provider_directory_refresh_preset(raw_params_by_name)
        if importer == "provider-directory-fhir"
        else raw_params_by_name
    )
    if importer == "provider-directory-fhir":
        is_retained_pagination_reset_allowed(effective_params_by_name)
    if importer == "npi" and any(
        bool(effective_params_by_name.get(parameter_name)) for parameter_name in ("test", "test_mode")
    ):
        raise ValueError("NPI test mode requires an isolated database")
    return effective_params_by_name


async def _normalize_validated_import_params(
    importer: str,
    request_payload_map: dict[str, Any],
    effective_params_by_name: dict[str, Any],
) -> dict[str, Any]:
    imports = _imports_facade()
    _reject_control_current_version_census(importer, effective_params_by_name)
    imports._assert_ptg_rebuild_request_params(importer, effective_params_by_name)
    imports._validate_provider_directory_profile_execution_params(importer, effective_params_by_name)
    imports._validate_plan_pricing_prewarm_params(importer, effective_params_by_name)
    imports._validate_plan_pricing_em_distance_params(importer, effective_params_by_name)
    if importer == "ptg-provider-membership-projection":
        from api.ptg_membership_contract import validate_params

        validate_params(effective_params_by_name)
    if importer == "plan-pricing-code-projection":
        from api.plan_pricing_code_contract import validate_params

        validate_params(effective_params_by_name)
    validate_em_attribution_params(importer, effective_params_by_name)
    validated_hospital_params = await imports._validate_hospital_price_params(importer, effective_params_by_name)
    if validated_hospital_params is not None:
        effective_params_by_name = validated_hospital_params
    if importer == "provider-directory-fhir":
        validated_publication_candidate_from_params(effective_params_by_name)
    normalized_params_by_name = (
        normalize_protected_rate_params(effective_params_by_name)
        if importer == "ptg"
        else dict(effective_params_by_name)
    )
    validated_collection_dispatch(importer, normalized_params_by_name)
    if importer == "ptg" and (
        protected_frozen_tuple_presence(normalized_params_by_name)
        or protected_singleton_direct_presence(normalized_params_by_name)
    ):
        protected_id = normalized_params_by_name["source_file_import_id"]
        if (
            str(request_payload_map.get("source_file_import_id") or "").strip() != protected_id
            or str(request_payload_map.get("import_id") or "").strip() != protected_id
        ):
            raise ValueError("protected outer and nested source_file_import_id and import_id must all match")
    return normalized_params_by_name


async def _find_pre_admission_replay(
    importer: str,
    request_payload_map: dict[str, Any],
    pricing_request_by_field: dict[str, Any],
    *,
    idempotency_key: str | None,
    is_ptg_source_file_admission: bool,
) -> tuple[dict[str, Any], bool] | None:
    imports = _imports_facade()
    normalized_params_by_name = request_payload_map["params"]
    if (
        idempotency_key
        and importer not in {"provider-directory-fhir", "hospital-prices"}
        and not is_ptg_source_file_admission
    ):
        replayed_run = await imports._idempotent_import_run(importer, idempotency_key, params=normalized_params_by_name)
        if replayed_run:
            require_pricing_replay(replayed_run, pricing_request_by_field)
            pricing_admission.require_pricing_admission(replayed_run)
            imports._validate_massachusetts_request(importer, normalized_params_by_name, replayed_run)
            return await imports._import_replay_response(replayed_run, pricing_request_by_field)
    if (
        importer not in {"provider-directory-fhir", "hospital-prices"}
        and not is_ptg_source_file_admission
        and not imports._is_parallel_active_importer_run_allowed(importer, request_payload_map, idempotency_key)
    ):
        active_importer = await imports.find_earliest_active_run_by_importer(importer)
        if active_importer:
            pricing_admission.require_release_pricing_replay(active_importer, pricing_request_by_field)
            await imports.recheck_collection_replay(normalized_params_by_name, active_importer)
            imports._validate_massachusetts_request(importer, normalized_params_by_name, active_importer)
            imports._validate_registry_cms_source_params(importer, normalized_params_by_name, active_importer)
            return await imports._import_replay_response(active_importer, pricing_request_by_field)
    return None


def _initial_import_run_metrics(
    importer: str,
    run_id: str,
    import_run_values_by_name: dict[str, Any],
) -> dict[str, Any]:
    imports = _imports_facade()
    if importer not in {"places-zcta", "nucc", "code-sets"} and importer not in imports.PRICING_IMPORTERS:
        return {}
    adapter = imports._SINGLE_JOB_ADAPTERS[importer]
    metrics_by_name: dict[str, Any] = {
        "enqueue_adapter": "arq_single_job",
        "queue": adapter["queue"],
        "function": adapter["function"],
        "job_id": imports._enqueue_job_options(adapter, import_run_values_by_name)["_job_id"],
    }
    if importer in imports.PRICING_IMPORTERS:
        metrics_by_name[DELIVERY_FIELD] = initial_delivery(run_id)
    return metrics_by_name


def _build_import_run_row(
    importer: str,
    request_payload_map: dict[str, Any],
    *,
    run_id: str,
    idempotency_key: str | None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    imports = _imports_facade()
    now = imports.utc_now()
    retry_of_run_id = str(request_payload_map.get("retry_of_run_id") or "").strip() or None
    raw_params = request_payload_map.get("params")
    normalized_params_by_name = raw_params if isinstance(raw_params, dict) else {}
    param_views = imports._import_param_views(importer, normalized_params_by_name, run_id=run_id)
    import_id = request_payload_map.get("import_id")
    if importer == "openaddresses":
        import_id = (
            import_id
            or normalized_params_by_name.get("import_id")
            or normalized_params_by_name.get("stage_suffix")
            or run_id
        )
    import_run_values_by_name: dict[str, Any] = {
        "run_id": run_id,
        "engine": imports.ENGINE_NAME,
        "node_id": imports.os.getenv("HLTHPRT_IMPORT_NODE_ID"),
        "importer": importer,
        "family": imports._importer_family(importer),
        "status": "queued",
        "phase_detail": "created",
        "params": param_views.persisted_by_name,
        "idempotency_key": idempotency_key,
        "triggered_by": imports._normalize_triggered_by(request_payload_map.get("triggered_by")),
        "schedule_id": request_payload_map.get("schedule_id"),
        "subscription_id": request_payload_map.get("subscription_id"),
        "source_file_import_id": request_payload_map.get("source_file_import_id"),
        "created_at": now,
        "heartbeat_at": now,
        "progress": {"unit": "run", "total": 1, "done": 0, "pct": 0, "message": "queued"},
        "metrics": {},
        "error": None,
        "snapshot_id": None,
        "import_id": import_id,
        "retry_of_run_id": retry_of_run_id,
    }
    import_run_values_by_name["metrics"] = _initial_import_run_metrics(importer, run_id, import_run_values_by_name)
    if (
        importer == "code-sets"
        and imports.os.getenv("HLTHPRT_CODE_SETS_PUBLICATION_MODE", "native") == "legacy-mutable"
        and (imports.db._transaction_binding() is not None or imports.db._reader_binding() is not None)
    ):
        raise RuntimeError("CodeSets admission requires its own commit boundary")
    return import_run_values_by_name, param_views.enqueue_by_name


async def _admit_or_replay_import_row(
    importer: str,
    import_run_values_by_name: dict[str, Any],
    pricing_request_by_field: dict[str, Any],
    normalized_params_by_name: dict[str, Any],
    *,
    idempotency_key: str | None,
    is_ptg_source_file_admission: bool,
) -> tuple[dict[str, Any], bool] | None:
    imports = _imports_facade()
    try:
        blocking_run = await imports._admit_import_row(
            importer,
            import_run_values_by_name,
            is_ptg_source_file_admission=is_ptg_source_file_admission,
        )
        if blocking_run:
            return await imports._import_replay_response(blocking_run, pricing_request_by_field)
    except IntegrityError:
        if idempotency_key:
            replayed_run = await imports._idempotent_import_run(
                importer,
                idempotency_key,
                params=normalized_params_by_name,
            )
            if replayed_run:
                require_pricing_replay(replayed_run, pricing_request_by_field)
                imports._validate_massachusetts_request(importer, normalized_params_by_name, replayed_run)
                if importer == "hospital-prices" and not imports._is_exact_hospital_price_replay(
                    import_run_values_by_name,
                    replayed_run,
                ):
                    raise ValueError("hospital-price idempotency key belongs to a different import request") from None
                pricing_admission.require_pricing_admission(replayed_run)
                return await imports._import_replay_response(replayed_run, pricing_request_by_field)
        raise
    return None


async def _dispatch_admitted_import_run(
    importer: str,
    run_id: str,
    import_run_values_by_name: dict[str, Any],
    normalized_params_by_name: dict[str, Any],
    enqueue_params_by_name: dict[str, Any],
) -> tuple[dict[str, Any] | None, bool]:
    imports = _imports_facade()
    if imports.factor_admission.is_factor_build(importer, normalized_params_by_name):
        return await imports.factor_admission.deliver_pending_factor_run(import_run_values_by_name), True
    if importer == "nucc":
        return await imports._enqueue_nucc_run(import_run_values_by_name, enqueue_params_by_name), True
    enqueue_outcome = await imports._enqueue_import_start(
        {
            **import_run_values_by_name,
            "params": enqueue_params_by_name,
        }
    )
    import_run_values_by_name.update(enqueue_outcome)
    public_run_by_name = await imports._persist_enqueue_result(run_id, importer, import_run_values_by_name)
    imports.enqueue_status_event(public_run_by_name)
    imports._write_run_live_progress(public_run_by_name, publish_event=False)
    return public_run_by_name, True


async def _prepare_enriched_import_request(
    importer: str,
    request_payload_map: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, Any], str, str | None, bool]:
    imports = _imports_facade()
    effective_params_by_name = await _prepare_effective_import_params(importer, request_payload_map)
    normalized_params_by_name = await _normalize_validated_import_params(
        importer, request_payload_map, effective_params_by_name
    )
    enriched_request = {**request_payload_map, "params": normalized_params_by_name}
    if importer == "provider-directory-fhir":
        enriched_request["retry_of_run_id"] = retained_pagination_retry_parent(enriched_request)
    source_file_import_id = (
        imports.source_file_import_id_from_payload(enriched_request, required=False) if importer == "ptg" else None
    )
    is_ptg_source_file_admission = source_file_import_id is not None
    if source_file_import_id is not None:
        enriched_request = {
            **enriched_request,
            "source_file_import_id": source_file_import_id,
            "import_id": source_file_import_id,
        }
    idempotency_key = str(enriched_request.get("idempotency_key") or "").strip() or None
    run_id = str(enriched_request.get("run_id") or "").strip() or imports._new_run_id()
    pricing_request_by_field = {
        **enriched_request,
        "engine": imports.ENGINE_NAME,
        "node_id": imports.os.getenv("HLTHPRT_IMPORT_NODE_ID"),
        "importer": importer,
        "run_id": run_id,
        "triggered_by": imports._normalize_triggered_by(enriched_request.get("triggered_by")),
        "idempotency_key": idempotency_key,
        "retry_of_run_id": str(enriched_request.get("retry_of_run_id") or "").strip() or None,
    }
    return enriched_request, pricing_request_by_field, run_id, idempotency_key, is_ptg_source_file_admission


async def create_import_run(
    request_payload_map: dict[str, Any],
) -> tuple[dict[str, Any] | None, bool]:
    """Create and enqueue an import run unless admission deduplicates it."""
    imports = _imports_facade()
    importer = str(request_payload_map.get("importer") or "").strip()
    if importer not in imports.importer_names():
        raise ValueError(f"unknown importer: {importer}")
    (
        enriched_request,
        pricing_request_by_field,
        run_id,
        idempotency_key,
        is_ptg_source_file_admission,
    ) = await _prepare_enriched_import_request(importer, request_payload_map)
    await admit_pricing_request(pricing_request_by_field)
    imports.factor_admission.require_factor_release(pricing_request_by_field)
    if replay := await _find_pre_admission_replay(
        importer,
        enriched_request,
        pricing_request_by_field,
        idempotency_key=idempotency_key,
        is_ptg_source_file_admission=is_ptg_source_file_admission,
    ):
        return replay
    import_run_values_by_name, enqueue_params_by_name = _build_import_run_row(
        importer, enriched_request, run_id=run_id, idempotency_key=idempotency_key
    )
    normalized_params_by_name = enriched_request["params"]
    if admission_replay := await _admit_or_replay_import_row(
        importer,
        import_run_values_by_name,
        pricing_request_by_field,
        normalized_params_by_name,
        idempotency_key=idempotency_key,
        is_ptg_source_file_admission=is_ptg_source_file_admission,
    ):
        return admission_replay
    return await _dispatch_admitted_import_run(
        importer, run_id, import_run_values_by_name, normalized_params_by_name, enqueue_params_by_name
    )
