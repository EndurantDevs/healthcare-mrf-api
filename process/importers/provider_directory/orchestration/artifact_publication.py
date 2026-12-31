# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Decomposed provider-directory artifact publication pipeline."""

from __future__ import annotations

from functools import partial
from typing import Any

from process import provider_directory_address_overlay_keys as overlay_keys
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.orchestration.address_overlay_publish import (
    publish_provider_directory_address_overlay,
)
from process.importers.provider_directory.orchestration.location_archive import (
    publish_provider_directory_location_archive,
)
from process.importers.provider_directory.orchestration.network_catalog import (
    publish_provider_directory_network_catalog,
)
from process.importers.provider_directory.orchestration.table_bootstrap import _prepare_import_seen_stage_lookup
from process.importers.provider_directory.projection.profile_publish import (
    _publish_provider_directory_profile_target,
)
from process.importers.provider_directory.publication import ProviderDirectoryArtifactPublishRequest

__all__ = ("_publish_provider_directory_artifacts",)


async def _mark_artifact_publish_step(
    request: ProviderDirectoryArtifactPublishRequest,
    *,
    done: int,
    message: str,
) -> None:
    await monolith_attr("_mark_provider_directory_progress")(
        request.run_id,
        phase="provider-directory publishing artifacts",
        details=monolith_attr("_provider_directory_progress_details")(
            stage_ordinal=monolith_attr("PROVIDER_DIRECTORY_PROGRESS_STAGE_PUBLISH")
        ),
        done=done,
        total=7,
        message=message,
        metrics=request.metrics,
    )


async def _publish_location_contacts_and_coords(
    request: ProviderDirectoryArtifactPublishRequest,
) -> None:
    target_enabled = monolith_attr("is_provider_directory_publish_target_enabled")
    skipped_fn = monolith_attr("_provider_directory_publish_target_skipped")
    if target_enabled(request.publish_artifacts_targets, "location_contacts"):
        request.metrics["location_contacts_backfilled"] = await monolith_attr(
            "backfill_provider_directory_location_contacts"
        )()
        contacts_msg = (
            "backfilled Provider Directory location contacts; "
            f"rows={request.metrics['location_contacts_backfilled'].get('location_contact_rows_updated', 0)}"
        )
    else:
        request.metrics["location_contacts_backfilled"] = skipped_fn()
        contacts_msg = "skipped Provider Directory location contact backfill"
    await _mark_artifact_publish_step(request, done=1, message=contacts_msg)

    if target_enabled(request.publish_artifacts_targets, "location_coordinates"):
        request.metrics["location_coordinates_backfilled"] = await monolith_attr(
            "backfill_provider_directory_location_coordinates"
        )(
            run_id=request.address_key_run_id,
            source_ids=request.source_ids,
            seen_table=request.seen_table,
        )
        coords_msg = (
            "backfilled Provider Directory location coordinates; "
            f"rows={request.metrics['location_coordinates_backfilled']}"
        )
    else:
        request.metrics["location_coordinates_backfilled"] = skipped_fn()
        coords_msg = "skipped Provider Directory location coordinate backfill"
    await _mark_artifact_publish_step(request, done=2, message=coords_msg)


async def _publish_npis_and_address_keys(
    request: ProviderDirectoryArtifactPublishRequest,
) -> None:
    target_enabled = monolith_attr("is_provider_directory_publish_target_enabled")
    skipped_fn = monolith_attr("_provider_directory_publish_target_skipped")
    if request.seen_table:
        await monolith_override("_prepare_import_seen_stage_lookup", _prepare_import_seen_stage_lookup)(
            request.seen_table
        )
    should_backfill_resource_id_npis = any(
        target_enabled(request.publish_artifacts_targets, artifact_target_name)
        for artifact_target_name in (
            "resource_id_npis",
            "location_archive",
            "address_overlay",
            "profile",
            "corroboration",
        )
    )
    capacity_admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if should_backfill_resource_id_npis and capacity_admission is not None:
        await monolith_attr("_assert_no_provider_directory_resource_id_npi_backfill_candidates")(
            monolith_attr("_schema")(), request.source_ids
        )
        request.metrics["resource_id_npis_backfilled"] = {
            "skipped": True,
            "reason": "capacity_admitted_preflight_zero",
        }
    elif should_backfill_resource_id_npis:
        request.metrics["resource_id_npis_backfilled"] = await monolith_attr(
            "backfill_provider_directory_resource_id_npis"
        )(
            run_id=request.address_key_run_id,
            source_ids=request.source_ids,
            seen_table=request.seen_table,
        )
    else:
        request.metrics["resource_id_npis_backfilled"] = skipped_fn()
    if target_enabled(request.publish_artifacts_targets, "location_address_keys"):
        request.metrics["location_address_keys_stamped"] = await monolith_attr(
            "publish_provider_directory_location_address_keys"
        )(
            run_id=request.address_key_run_id,
            source_ids=request.source_ids,
            seen_table=request.seen_table,
        )
        keys_msg = (
            f"stamped Provider Directory location address keys; rows={request.metrics['location_address_keys_stamped']}"
        )
    else:
        request.metrics["location_address_keys_stamped"] = skipped_fn()
        keys_msg = "skipped Provider Directory location address key stamping"
    await _mark_artifact_publish_step(request, done=3, message=keys_msg)


async def _publish_location_archive_stage(
    request: ProviderDirectoryArtifactPublishRequest,
    artifact_bundle: Any,
) -> None:
    target_enabled = monolith_attr("is_provider_directory_publish_target_enabled")
    skipped_fn = monolith_attr("_provider_directory_publish_target_skipped")
    if not target_enabled(request.publish_artifacts_targets, "location_archive"):
        request.metrics["location_archive"] = skipped_fn()
        return
    from process.provider_directory_cms_preparation import _ACTIVE as nonprofile_admission

    if artifact_bundle is not None and (
        nonprofile_admission.get() is not None or "cms-npd" in (request.source_ids or ())
    ):
        from process.provider_directory_cms_archive import prepare_archive_delta

        if artifact_bundle.archive_delta is not None:
            raise RuntimeError("provider_directory_candidate_archive_preparation_duplicate")
        artifact_bundle.archive_delta, request.metrics["location_archive"] = await prepare_archive_delta(
            monolith_module(),
            monolith_attr("_schema")(),
            run_id=request.effective_publish_scope_run_id,
            source_ids=request.source_ids,
            seen_table=request.seen_table,
        )
    else:
        request.metrics["location_archive"] = await monolith_override(
            "publish_provider_directory_location_archive", publish_provider_directory_location_archive
        )(
            run_id=request.effective_publish_scope_run_id,
            source_ids=request.source_ids,
            seen_table=request.seen_table,
        )


async def _publish_address_overlay_stage(
    request: ProviderDirectoryArtifactPublishRequest,
    artifact_bundle: Any,
) -> None:
    target_enabled = monolith_attr("is_provider_directory_publish_target_enabled")
    skipped_fn = monolith_attr("_provider_directory_publish_target_skipped")
    if target_enabled(request.publish_artifacts_targets, "address_overlay"):
        overlay_options: dict[str, Any] = {
            "run_id": request.effective_publish_scope_run_id,
            "source_ids": request.address_artifact_source_ids,
        }
        if artifact_bundle is not None:
            overlay_options["defer_cutover"] = True
        archive_overrides = (
            artifact_bundle.archive_delta.relation_overrides
            if artifact_bundle is not None and artifact_bundle.archive_delta is not None
            else {}
        )
        report_overlay_step = monolith_override("partial", partial)(
            monolith_attr("_mark_provider_directory_progress"),
            request.run_id,
            phase="provider-directory publishing artifacts",
            details=monolith_attr("_provider_directory_progress_details")(
                stage_ordinal=monolith_attr("PROVIDER_DIRECTORY_PROGRESS_STAGE_PUBLISH")
            ),
            done=3,
            total=7,
            metrics=request.metrics,
        )
        with (
            monolith_attr("_provider_directory_artifact_relation_scope")(archive_overrides),
            monolith_override("overlay_keys", overlay_keys).build_scope(request.run_id, report_overlay_step),
        ):
            overlay_outcome = await monolith_override(
                "publish_provider_directory_address_overlay", publish_provider_directory_address_overlay
            )(**overlay_options)
        request.metrics["address_overlay"] = monolith_attr("_collect_provider_directory_artifact_stage")(
            overlay_outcome, artifact_bundle
        )
    else:
        request.metrics["address_overlay"] = skipped_fn()
    address_artifact_message = (
        "published Provider Directory locations to address archive; "
        f"inserted={request.metrics['location_archive'].get('inserted', 0)} "
        f"updated={request.metrics['location_archive'].get('provenance_updates', 0)}"
    )
    if not target_enabled(request.publish_artifacts_targets, "location_archive") and not target_enabled(
        request.publish_artifacts_targets, "address_overlay"
    ):
        address_artifact_message = "skipped Provider Directory location archive and address overlay publish"
    await _mark_artifact_publish_step(request, done=4, message=address_artifact_message)


async def _publish_catalog_and_corroboration(
    request: ProviderDirectoryArtifactPublishRequest,
    artifact_bundle: Any,
) -> None:
    target_enabled = monolith_attr("is_provider_directory_publish_target_enabled")
    skipped_fn = monolith_attr("_provider_directory_publish_target_skipped")
    if target_enabled(request.publish_artifacts_targets, "network_catalog"):
        catalog_options: dict[str, Any] = {
            "run_id": request.effective_publish_scope_run_id,
            "source_ids": request.source_ids,
        }
        if artifact_bundle is not None:
            catalog_options["defer_cutover"] = True
        catalog_outcome = await monolith_override(
            "publish_provider_directory_network_catalog", publish_provider_directory_network_catalog
        )(**catalog_options)
        request.metrics["network_catalog"] = monolith_attr("_collect_provider_directory_artifact_stage")(
            catalog_outcome, artifact_bundle
        )
        catalog_msg = (
            f"published Provider Directory network catalog; rows={request.metrics['network_catalog'].get('rows', 0)}"
        )
    else:
        request.metrics["network_catalog"] = skipped_fn()
        catalog_msg = "skipped Provider Directory network catalog publish"
    await _mark_artifact_publish_step(request, done=6, message=catalog_msg)

    request.metrics["publish_corroboration"] = request.publish_corroboration
    if request.publish_corroboration and target_enabled(request.publish_artifacts_targets, "corroboration"):
        request.metrics["ptg_corroboration_view_published"] = await monolith_attr(
            "_is_provider_directory_corroboration_artifact_published"
        )(
            source_ids=request.address_artifact_source_ids,
            network_catalog_metrics=request.metrics["network_catalog"],
            artifact_bundle=artifact_bundle,
        )
        corrob_msg = "published Provider Directory PTG corroboration artifacts"
    elif request.publish_corroboration:
        request.metrics["ptg_corroboration_view_published"] = False
        request.metrics["ptg_corroboration_view_skipped"] = skipped_fn()
        corrob_msg = "skipped Provider Directory PTG corroboration artifacts"
    else:
        request.metrics["ptg_corroboration_view_published"] = False
        request.metrics["ptg_corroboration_view_skipped"] = {"reason": "publish_corroboration_disabled"}
        corrob_msg = "skipped Provider Directory PTG corroboration artifacts"
    await _mark_artifact_publish_step(request, done=7, message=corrob_msg)


async def _publish_provider_directory_artifacts(
    request: ProviderDirectoryArtifactPublishRequest,
) -> dict[str, Any]:
    """Publish provider directory artifacts for provider-directory serving."""
    artifact_bundle = monolith_attr("_PROVIDER_DIRECTORY_ARTIFACT_BUNDLE").get()
    request.metrics["publish_artifacts_targets"] = (
        sorted(request.publish_artifacts_targets) if request.publish_artifacts_targets is not None else "all"
    )
    await _mark_artifact_publish_step(request, done=0, message="publishing Provider Directory address artifacts")
    await _publish_location_contacts_and_coords(request)
    await _publish_npis_and_address_keys(request)
    await _publish_location_archive_stage(request, artifact_bundle)
    await _publish_address_overlay_stage(request, artifact_bundle)
    request.metrics["profile"], profile_message = await monolith_override(
        "_publish_provider_directory_profile_target", _publish_provider_directory_profile_target
    )(
        run_id=request.run_id,
        publish_artifacts_targets=request.publish_artifacts_targets,
        artifact_bundle=artifact_bundle,
    )
    await _mark_artifact_publish_step(request, done=5, message=profile_message)
    await _publish_catalog_and_corroboration(request, artifact_bundle)
    return request.metrics
