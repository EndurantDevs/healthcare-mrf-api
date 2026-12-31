# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Click CLI command definitions for importers, loaded lazily via process.registry."""

from __future__ import annotations

import json

import click

import process
from db.schema import resolve_target_schema
from process.provider_directory_fhir_census_contract import (
    acquisition_strategy_values as provider_directory_acquisition_strategy_values,
)
from process.provider_directory_refresh_preset import PROVIDER_DIRECTORY_REFRESH_PRESETS


@click.command(help="Run CMSGOV MRF Import")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
def mrf(test: bool):
    """Run the CMS machine-readable-file importer."""
    process._run(process.initiate_mrf(test_mode=test))


@click.command(help="Finish CMSGOV MRF Import")
@click.option("--test", is_flag=True, help="Finalize the test-schema import.")
@click.option("--import-id", help="Override the import_id/import_date used during finalize.")
def mrf_end(test: bool, import_id: str | None):
    """Finalize one CMS machine-readable-file import."""
    process._run(process.finish_mrf(test_mode=test, import_id=import_id))


@click.command(help="Run Plan Attributes Import from CMS.gov")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
def plan_attributes(test: bool):
    """Run the CMS plan-attribute importer."""
    process._run(process.initiate_plan_attributes(test_mode=test))


@click.command(help="Run NPPES Import with Weekly updates")
def npi():
    """Run the weekly NPPES provider import."""
    process._run(process.initiate_npi())


@click.command(help="Run Transparency in Coverage (PTG) Import")
@click.option("--toc-url", multiple=True, help="URL of a table-of-contents file to seed jobs (repeatable).")
@click.option(
    "--toc-list", type=click.Path(exists=True), help="Path to file containing TOC URLs (newline or JSON list)."
)
@click.option("--in-network-url", help="URL of a single in-network rates file.")
@click.option(
    "--in-network-urls", multiple=True, help="Complete explicit in-network rate URL set (repeatable; no truncation)."
)
@click.option("--allowed-url", help="URL of a single allowed-amounts file.")
@click.option("--provider-ref-url", help="URL of a provider-reference file.")
@click.option("--import-id", help="Override import id/date suffix for table names.")
@click.option("--source-key", help="Stable PTG2 payer/source key for independent current/previous publishing.")
@click.option("--import-month", help="Snapshot month for PTG2 imports (YYYY-MM-DD or YYYY-MM).")
@click.option("--max-files", type=int, help="Maximum discovered rate files to process.")
@click.option("--max-items", type=int, help="Maximum top-level rate items to parse per file.")
@click.option("--plan-id", multiple=True, help="Only process TOC structures containing this plan id (repeatable).")
@click.option(
    "--plan-name-contains",
    multiple=True,
    help="Only process TOC structures whose plan/sponsor/issuer text contains this value (repeatable).",
)
@click.option("--plan-market-type", multiple=True, help="Only process TOC structures with this market type.")
@click.option(
    "--file-url-contains",
    multiple=True,
    help="Only process discovered rate files whose URL or description contains this value (repeatable).",
)
@click.option(
    "--reuse-raw-artifacts/--no-reuse-raw-artifacts",
    default=True,
    help="Reuse retained PTG2 raw artifacts when server metadata or hashes prove they are unchanged.",
)
@click.option(
    "--keep-partial-artifacts/--cleanup-partial-artifacts",
    default=None,
    help="Keep partial PTG2 raw downloads on failure for resume/debug runs (env: HLTHPRT_PTG2_KEEP_PARTIAL_ARTIFACTS).",
)
@click.option(
    "--keep-artifacts-on-failure",
    is_flag=True,
    help="Alias for --keep-partial-artifacts to explicitly retain failed-download artifacts for reruns.",
)
@click.option(
    "--_full-rebuild-token",
    "_full_rebuild_token",
    hidden=True,
)
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
def ptg(**options):
    """Run a filtered Transparency in Coverage import."""
    if options.pop("_full_rebuild_token", None) is not None:
        raise click.UsageError("controlled PTG rebuilds must be requested through import control")
    if options.pop("keep_artifacts_on_failure", False):
        options["keep_partial_artifacts"] = True
    options["test_mode"] = options.pop("test")
    for source_name, target_name in (
        ("toc_url", "toc_urls"),
        ("plan_id", "plan_ids"),
        ("plan_market_type", "plan_market_types"),
    ):
        options[target_name] = list(options.pop(source_name))
    if "in_network_urls" in options:
        options["in_network_urls"] = list(options["in_network_urls"] or ()) or None
    options["plan_name_contains"] = list(options["plan_name_contains"])
    options["file_url_contains"] = list(options["file_url_contains"])
    process._run(process.initiate_ptg(**options))


@click.command(help="Audit and activate one validated strict-V3 PTG candidate")
@click.option(
    "--candidate-run-id",
    required=True,
    help="Public PTG candidate import run id.",
)
@click.option("--snapshot-id", help="Optional snapshot id corroboration.")
@click.option("--import-id", help="Optional PTG import id corroboration.")
@click.option(
    "--candidate-audit-mode",
    type=click.Choice(("audit_and_activate", "audit_only")),
    default="audit_and_activate",
    show_default=True,
    help="Audit and activate by default, or retain an inactive attested candidate.",
)
def ptg_candidate_audit(
    candidate_run_id: str,
    snapshot_id: str | None,
    import_id: str | None,
    candidate_audit_mode: str,
):
    """Run the release audit that can activate one strict V3 candidate."""

    audit_parameters_by_name = {
        "candidate_run_id": candidate_run_id,
        "snapshot_id": snapshot_id,
        "import_id": import_id,
    }
    if candidate_audit_mode == "audit_only":
        audit_parameters_by_name["candidate_audit_mode"] = candidate_audit_mode
    process._run(process.initiate_ptg_candidate_audit(**audit_parameters_by_name))


@click.command(help="Run NUCC Taxonomy Import")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
def nucc(test: bool):
    """Run the NUCC taxonomy importer."""
    process._run(process.initiate_nucc(test_mode=test))


@click.command(help="Run CMS official RC/POS code-set import")
@click.option("--test", is_flag=True, help="Import a small official-code sample for a quick smoke run.")
def code_sets(test: bool):
    """Run the CMS reference code-set importer."""
    process._run(process.initiate_code_sets(test_mode=test))


@click.command(help="Run CMS MS-DRG reference import")
@click.option("--test", is_flag=True, help="Import a small MS-DRG sample for a quick smoke run.")
@click.option(
    "--include-relationships/--skip-relationships",
    default=True,
    help="Load MS-DRG to ICD-10-CM/PCS relationship indexes.",
)
@click.option("--relationship-page-limit", type=int, help="Limit ICD-10 index pages for controlled partial runs.")
@click.option("--concurrency", type=int, help="Maximum concurrent CMS manual index page downloads.")
@click.option("--source-url", help="Override CMS MS-DRG landing page URL.")
@click.option("--manual-toc-url", help="Override CMS MS-DRG definitions manual table-of-contents URL.")
@click.option("--import-id", help="Override staging suffix/import id.")
def ms_drg(
    test: bool,
    include_relationships: bool,
    relationship_page_limit: int | None,
    concurrency: int | None,
    source_url: str | None,
    manual_toc_url: str | None,
    import_id: str | None,
):
    """Run the CMS MS-DRG reference importer."""
    process._run(
        process.initiate_ms_drg(
            test_mode=test,
            include_relationships=include_relationships,
            relationship_page_limit=relationship_page_limit,
            concurrency=concurrency,
            source_url=source_url,
            manual_toc_url=manual_toc_url,
            import_id=import_id,
        )
    )


@click.command(help="Run clinical condition/treatment reference import")
@click.option("--test", is_flag=True, help="Import a small official-code sample for a quick smoke run.")
@click.option("--import-id", help="Override import id/date suffix for table names.")
@click.option("--sources", help="Comma-separated sources: icd10cm,mesh,rxnorm,snomed,medrt.")
@click.option("--artifact-root", help="Directory for retained terminology source artifacts.")
@click.option("--force-download", is_flag=True, help="Redownload source artifacts even when retained files exist.")
def clinical_reference(
    test: bool, import_id: str | None, sources: str | None, artifact_root: str | None, force_download: bool
):
    """Import configured clinical terminology reference sources."""
    process._run(
        process.initiate_clinical_reference(
            test_mode=test,
            import_id=import_id,
            sources=sources,
            artifact_root=artifact_root,
            force_download=force_download,
        )
    )


@click.command(help="Run terminology synonym/crosswalk materialization import")
@click.option("--test", is_flag=True, help="Build from a staged test import id.")
@click.option("--import-id", help="Override import id/date suffix for staging.")
def terminology_synonyms(test: bool, import_id: str | None):
    """Materialize terminology synonym and crosswalk indexes."""
    process._run(process.initiate_terminology_synonyms(test_mode=test, import_id=import_id))


@click.command(help="Run CMS claims pricing import")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
@click.option("--import-id", help="Override import id/date suffix for table names.")
def claims_pricing(test: bool, import_id: str | None):
    """Run the CMS claims-pricing importer."""
    process._run(process.initiate_claims_pricing(test_mode=test, import_id=import_id))


@click.command(help="Run CMS procedures claims import")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
@click.option("--import-id", help="Override import id/date suffix for table names.")
def claims_procedures(test: bool, import_id: str | None):
    """Run the CMS claims-procedure importer."""
    process._run(process.initiate_claims_pricing(test_mode=test, import_id=import_id))


@click.command(help="Finish CMS claims pricing import for a queued run id")
@click.option("--import-id", required=True, help="Import id/date suffix used for staging tables.")
@click.option("--run-id", required=True, help="Run id emitted by `start claims-pricing`.")
@click.option("--test", is_flag=True, help="Use test DB suffix when finalizing.")
@click.option("--manifest-path", help="Optional manifest path override.")
def claims_pricing_end(import_id: str, run_id: str, test: bool, manifest_path: str | None):
    """Finalize one queued claims-pricing import."""
    process._run(
        process.finish_claims_pricing(
            import_id=import_id,
            run_id=run_id,
            test_mode=test,
            manifest_path=manifest_path,
        )
    )


@click.command(help="Run CMS Part D drug claims import")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
@click.option("--import-id", help="Override import id/date suffix for table names.")
def drug_claims(test: bool, import_id: str | None):
    """Run the CMS Part D claims importer."""
    process._run(process.initiate_drug_claims(test_mode=test, import_id=import_id))


@click.command(help="Finish CMS Part D drug claims import for a queued run id")
@click.option("--import-id", required=True, help="Import id/date suffix used for staging tables.")
@click.option("--run-id", required=True, help="Run id emitted by `start drug-claims`.")
@click.option("--test", is_flag=True, help="Use test DB suffix when finalizing.")
@click.option("--manifest-path", help="Optional manifest path override.")
def drug_claims_end(import_id: str, run_id: str, test: bool, manifest_path: str | None):
    """Finalize one queued Part D claims import."""
    process._run(
        process.finish_drug_claims(
            import_id=import_id,
            run_id=run_id,
            test_mode=test,
            manifest_path=manifest_path,
        )
    )


@click.command(help="Run provider quality import (QPP + SVI + claims-derived quality model)")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
@click.option("--import-id", help="Override import id/date suffix for table names.")
def provider_quality(test: bool, import_id: str | None):
    """Run the provider-quality importer."""
    process._run(process.initiate_provider_quality(test_mode=test, import_id=import_id))


@click.command(help="Run provider enrichment import (PECOS + Medicare enrollment)")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
def provider_enrichment(test: bool):
    """Run the provider-enrichment importer."""
    process._run(process.initiate_provider_enrichment(test_mode=test))


@click.command(help="Run payer Provider Directory FHIR source/catalog/resource import")
@click.option("--test", is_flag=True, help="Use a tiny built-in source fixture for a quick smoke run.")
@click.option("--seed-db-path", help="Path to provider-directory-db SQLite seed file.")
@click.option("--seed-db-url", help="URL for provider-directory-db SQLite seed file.")
@click.option(
    "--retest-results-path", help="Path to provider-directory-db retest_results.json supplemental source file."
)
@click.option(
    "--retest-results-url", help="URL for provider-directory-db retest_results.json supplemental source file."
)
@click.option("--credential-config-file", help="Path to secret-backed Provider Directory credentials JSON file.")
@click.option("--run-id", help="Existing Provider Directory FHIR run id to scope artifact publishing.")
@click.option("--retry-of-run-id", help="Immediate failed run whose exact census checkpoint is resumed.")
@click.option(
    "--pagination-root-run-id",
    "provider_directory_pagination_root_run_id",
    help="Immutable acquisition root shared by an exact census retry.",
)
@click.option(
    "--restart-expired-current-census-slice/--no-restart-expired-current-census-slice",
    default=True,
    show_default=True,
    help=(
        "Allow a direct current-census retry to reset one expired resource "
        "slice; disable after that reset for a guarded continuation."
    ),
)
@click.option(
    "--acquisition-strategy",
    "provider_directory_acquisition_strategy",
    type=click.Choice(provider_directory_acquisition_strategy_values()),
    default="configured",
    show_default=True,
    help="Select configured acquisition or a manual cutoff-bounded current-version census.",
)
@click.option(
    "--census-cutoff",
    "provider_directory_census_cutoff",
    help=(
        "Timezone-aware exclusive _lastUpdated upper bound for a manual "
        "current-version census; this does not create a historical snapshot."
    ),
)
@click.option(
    "--source-id",
    multiple=True,
    help="Provider Directory source id to scope artifact publishing. Can be passed more than once.",
)
@click.option("--limit", type=int, help="Maximum seed sources to process.")
@click.option("--source-query", help="Case-insensitive org/plan substring filter for the seed database.")
@click.option(
    "--refresh-preset",
    type=click.Choice(PROVIDER_DIRECTORY_REFRESH_PRESETS, case_sensitive=False),
    help="Named Provider Directory refresh defaults, e.g. monthly-full for scheduled full resource imports.",
)
@click.option(
    "--include-supplemental-catalogs/--no-include-supplemental-catalogs",
    default=None,
    help="Include payer-specific supplemental Provider Directory catalog pages. Defaults on for monthly-full.",
)
@click.option("--seed-only", is_flag=True, help="Load source rows without probing endpoints.")
@click.option("--no-probe", is_flag=True, help="Skip CapabilityStatement probes.")
@click.option(
    "--import-resources",
    is_flag=True,
    default=None,
    help="Fetch resources from importable FHIR endpoints.",
)
@click.option(
    "--uhc-catalog-set-sha256",
    help="Require this exact current catalog when importing the UHC source.",
)
@click.option("--cms-npd-rollback-vector-sha256", help="Replay one previously published retained CMS release vector.")
@click.option("--cms-npd-rollback-root-run-id", help="Stable root run id when retrying the same CMS rollback.")
@click.option(
    "--cms-npd-retained-operation",
    type=click.Choice(("baseline", "rollback")),
    help="Select an approved retained CMS baseline or rollback.",
)
@click.option("--cms-npd-retained-vector-sha256", help="Exact approved retained CMS release vector.")
@click.option("--cms-npd-retained-receipt-sha256", help="SHA-256 of the approved complete retained CMS receipt bytes.")
@click.option(
    "--dataset-rehydrate-only",
    is_flag=True,
    help="Rebuild typed rows from one retained current dataset without network calls.",
)
@click.option("--rehydrate-dataset-id", help="Exact current immutable dataset id to rehydrate.")
@click.option("--rehydrate-acquisition-root-run-id", help="Exact acquisition root run id recorded by the dataset.")
@click.option(
    "--rehydrate-resource", multiple=True, help="Typed resource to rehydrate; defaults to the dataset profile."
)
@click.option("--rehydrate-batch-size", type=int, help="Retained payload rows per transactional rehydration batch.")
@click.option(
    "--canonical-backfill-only",
    is_flag=True,
    help="Populate canonical resource/source-edge tables from existing Provider Directory resource rows.",
)
@click.option(
    "--contact-backfill-only",
    is_flag=True,
    help="Populate canonical phone/fax columns from existing Provider Directory Location rows.",
)
@click.option(
    "--dataset-followup-only",
    is_flag=True,
    help="Emit the exact current source publication follow-up without acquiring or publishing data.",
)
@click.option(
    "--publish-artifacts-only",
    is_flag=True,
    help="Publish Provider Directory contact and address archive artifacts without fetching FHIR resources.",
)
@click.option(
    "--full-address-artifact-rebuild",
    is_flag=True,
    help=(
        "Rebuild every alias-bearing address serving artifact from the exact "
        "global dataset fence; requires publish-artifacts-only and no source scope."
    ),
)
@click.option(
    "--publish-artifacts-targets",
    help="Comma-separated Provider Directory artifact stages to publish; defaults to all stages.",
)
@click.option(
    "--publish-corroboration/--no-publish-corroboration",
    default=None,
    help=(
        "Rebuild the expensive Provider Directory/PTG corroboration relation during artifact publishing. "
        "Defaults off unless HLTHPRT_PROVIDER_DIRECTORY_PUBLISH_CORROBORATION is enabled."
    ),
)
@click.option(
    "--full-refresh/--sample-refresh",
    default=None,
    help="Default to unbounded resource/page scanning for full Provider Directory refreshes.",
)
@click.option(
    "--stale-cleanup/--no-stale-cleanup",
    default=False,
    help="Delete rows absent from a completed source/resource scan. Disabled unless explicitly requested.",
)
@click.option(
    "--publish-artifacts/--no-publish-artifacts",
    default=None,
    help="Refresh derived Provider Directory address/search artifacts. Defaults on only for full default resource imports.",
)
@click.option(
    "--publish-after-acquisition/--no-publish-after-acquisition",
    default=False,
    help="Publish the accumulated typed dataset only after checkpointed acquisition completes.",
)
@click.option(
    "--open-only/--include-credentialed",
    default=True,
    show_default=True,
    help=(
        "Limit resource fetches to sources marked open/none or passing unauthenticated metadata probe "
        "unless explicitly including credentialed endpoints."
    ),
)
@click.option(
    "--include-auth-required", is_flag=True, help="Attempt resources from seed rows last marked auth_required."
)
@click.option(
    "--resources",
    help="Resources to fetch as comma-separated text or a JSON array. Defaults to the full supported resource set.",
)
@click.option("--resource-limit", type=int, help="Rows per source/resource to retain.")
@click.option(
    "--resource-deadline-seconds", type=int, help="Maximum seconds to spend fetching one regular resource endpoint."
)
@click.option(
    "--linked-resource-limit", type=int, help="Referenced FHIR resources per source to fetch after paged resources."
)
@click.option(
    "--linked-resource-deadline-seconds",
    type=int,
    help="Maximum seconds to spend fetching linked resources per source.",
)
@click.option("--page-limit", type=int, help="Maximum FHIR pages per source/resource.")
@click.option("--page-count", type=int, help="FHIR _count page size.")
@click.option(
    "--stream-batch-size",
    type=int,
    help="Rows per streaming upsert batch. Use 0 to retain rows and upsert after each resource scan.",
)
@click.option(
    "--defer-typed-materialization/--no-defer-typed-materialization",
    default=False,
    help=(
        "Retain checkpointed endpoint rows and proof first; defer typed, canonical, "
        "and source-edge materialization to the exact rehydration/publish path."
    ),
)
@click.option(
    "--bulk-export/--no-bulk-export",
    default=None,
    help="Try FHIR Bulk Data $export for resource reads when the payer supports it; fallback to paginated reads when unsupported.",
)
@click.option("--source-concurrency", type=int, help="Concurrent source resource imports.")
@click.option(
    "--resource-scan-concurrency",
    type=click.IntRange(1, 3),
    help="Concurrent independent resource cursors for eligible imports.",
)
@click.option("--concurrency", type=int, help="Concurrent source metadata probes.")
@click.option("--timeout", type=int, help="Per-request timeout in seconds.")
@click.pass_context
def provider_directory_fhir(command_context, **options):
    """Run a configured Provider Directory FHIR refresh under its issued launcher."""
    options["test_mode"] = options.pop("test")
    source_ids = options.pop("source_id")
    options["source_ids"] = list(source_ids) if source_ids else None
    options["probe"] = not options.pop("no_probe")
    options["rehydrate_resources"] = list(options.pop("rehydrate_resource"))
    operation_runner = (
        command_context.obj.get("provider_directory_operation_runner")
        if isinstance(command_context.obj, dict)
        else None
    )
    if operation_runner is None:
        operation = process.initiate_provider_directory_fhir(**options)
    else:
        if not callable(operation_runner):
            raise click.ClickException("provider_directory_operation_runner must be callable")
        operation = operation_runner(process.initiate_provider_directory_fhir, options)
    process._run(operation)


@click.command(help="Backfill one fixed-size Provider Directory dataset receipt")
@click.option(
    "--dataset-id",
    required=True,
    help="Exact finalized dataset id to lock, stream-validate, and seal.",
)
def provider_directory_admission_backfill(dataset_id: str):
    """Revalidate and seal one legacy row in one database transaction."""

    click.echo(
        json.dumps(
            process._run(process.backfill_provider_directory_admission_seal(dataset_id)),
            sort_keys=True,
        )
    )


@click.command(help="Validate or store one compact Provider Directory selection receipt")
@click.option(
    "--dataset-id",
    required=True,
    help="Exact current published dataset id to validate.",
)
@click.option(
    "--apply",
    is_flag=True,
    help="Store the validated receipt; omitted is read-only.",
)
def provider_directory_selection_receipt_backfill(
    dataset_id: str,
    apply: bool,
):
    """Validate one bounded receipt, then optionally store it."""

    click.echo(
        json.dumps(
            process._run(
                process.backfill_provider_directory_selection_receipt(
                    dataset_id,
                    apply=apply,
                )
            ),
            sort_keys=True,
        )
    )


@click.command(help="Finish provider quality import for a queued run id")
@click.option("--import-id", required=True, help="Import id/date suffix used for staging tables.")
@click.option("--run-id", required=True, help="Run id emitted by `start provider-quality`.")
@click.option("--test", is_flag=True, help="Use test DB suffix when finalizing.")
@click.option("--manifest-path", help="Optional manifest path override.")
def provider_quality_end(import_id: str, run_id: str, test: bool, manifest_path: str | None):
    """Finalize one queued provider-quality import."""
    process._run(
        process.finish_provider_quality(
            import_id=import_id,
            run_id=run_id,
            test_mode=test,
            manifest_path=manifest_path,
        )
    )


@click.command(help="Run CMS Part D formulary + pharmacy network import (quarterly-first)")
@click.option("--test", is_flag=True, help="Process a smaller subset for a quick smoke run.")
@click.option("--import-id", help="Override import id/date suffix for table names.")
def partd_formulary_network(test: bool, import_id: str | None):
    """Run the Part D formulary and pharmacy-network importer."""
    process._run(process.initiate_partd_formulary_network(test_mode=test, import_id=import_id))


@click.command(help="Run state board pharmacy license import (NPI-first canonical)")
@click.option("--test", is_flag=True, help="Process a smaller synthetic subset for a quick smoke run.")
@click.option("--import-id", help="Override import id/date suffix for table names.")
def pharmacy_license(test: bool, import_id: str | None):
    """Run the state pharmacy-license importer."""
    process._run(process.initiate_pharmacy_license(test_mode=test, import_id=import_id))


@click.command(help="Run CDC PLACES ZCTA import (latest year only)")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
def places_zcta(test: bool):
    """Run the CDC PLACES ZCTA importer."""
    process._run(process.initiate_places_zcta(test_mode=test))


@click.command(help="Run LEHD/LODES workplace aggregate import")
@click.option("--test", is_flag=True, help="Process a small subset of states for a quick smoke run.")
def lodes(test: bool):
    """Run the LEHD workplace aggregate importer."""
    process._run(process.initiate_lodes(test_mode=test))


@click.command(help="Run CMS Medicare Enrollment Dashboard import")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
def medicare_enrollment(test: bool):
    """Run the CMS Medicare enrollment importer."""
    process._run(process.initiate_medicare_enrollment(test_mode=test))


@click.command(help="Run CMS Doctors and Clinicians import")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
@click.option(
    "--retained-source-manifest",
    type=click.Path(exists=True, dir_okay=False, readable=True),
    help="Replay retained bytes using their original closed source manifest.",
)
def cms_doctors(test: bool, retained_source_manifest: str | None = None):
    """Run the CMS Doctors and Clinicians importer."""
    options = {"retained_source_manifest": retained_source_manifest} if retained_source_manifest is not None else {}
    process._run(process.initiate_cms_doctors(test_mode=test, **options))


@click.command(help="Run CMS National Provider Directory typed import")
def cms_npd():
    """Queue the CMS National Provider Directory importer."""
    process._run(process.initiate_cms_npd())


@click.command(help="Run Facility Anchors import (HRSA FQHCs + CMS Hospitals)")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
def facility_anchors(test: bool):
    """Run the facility-anchor importer."""
    process._run(process.initiate_facility_anchors(test_mode=test))


@click.command(help="Check and import CMS Care Compare star ratings and clinical outcomes")
@click.option("--test", is_flag=True, help="Process a small sample of rows for a smoke run.")
@click.option("--force", is_flag=True, help="Re-download and publish even when CMS catalog metadata is unchanged.")
@click.option("--check-only", is_flag=True, help="Check CMS catalog freshness without downloading or publishing.")
def cms_star_ratings_command(test: bool, force: bool, check_only: bool):
    """Run the CMS Care Compare star ratings & clinical outcomes importer."""
    process._run(process.initiate_cms_star_ratings(test_mode=test, force_reimport=force, check_only=check_only))


@click.command(help="Refresh hospital-price to CMS Care Compare CCN crosswalk links without re-downloading CSVs")
def cms_star_ratings_relink_command():
    """Recompute hospital_price -> Care Compare CCN links."""
    from db.models import db as _db
    from process.ext.utils import my_init_db as _init_db

    async def _do_relink():
        await _init_db(_db)
        schema = resolve_target_schema(should_check_mismatch=False)
        return await process.refresh_hospital_price_care_compare_links(_db, schema)

    process._run(_do_relink())


@click.command(help="Run Pharmacy Economics import (SDUD + NADAC + FUL margins)")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
def pharmacy_economics(test: bool):
    """Run the pharmacy-economics importer."""
    process._run(process.initiate_pharmacy_economics(test_mode=test))


@click.command(help="Run unified entity-address materialization import")
@click.option("--test", is_flag=True, help="Process a small sample of data for a quick smoke run.")
@click.option("--limit-per-source", type=int, help="Limit rows per source for bounded smoke or pilot runs.")
@click.option(
    "--publish/--no-publish",
    default=None,
    help="Publish staged output; defaults to false in test mode and true otherwise.",
)
@click.option(
    "--refresh-mode",
    type=click.Choice(["full", "provider-directory-partial"], case_sensitive=False),
    default="full",
    show_default=True,
    help=(
        "full rebuilds all address-bearing sources; "
        "provider-directory-partial rebuilds changed Provider Directory serving rows via replacement-table publish."
    ),
)
@click.option(
    "--serving-only-refresh/--full-refresh-support",
    default=None,
    help="Publish only the denormalized serving table and leave support tables unchanged.",
)
@click.option(
    "--reuse-stage/--fresh-stage",
    default=None,
    help="Reuse an existing materialized entity-address stage table for the current import id.",
)
@click.option(
    "--reuse-raw-stage/--reload-raw-stage",
    default=None,
    help="Reuse the current import-date raw stage after validating its address generation.",
)
@click.option(
    "--keep-raw-stage/--drop-raw-stage",
    default=None,
    help="Retain the raw entity-address stage table after materialization for retry or inspection.",
)
@click.option("--provider-directory-run-id", help="Provider Directory FHIR run id to scope provider-directory-partial.")
@click.option(
    "--provider-directory-source-id",
    multiple=True,
    help="Provider Directory source id to scope provider-directory-partial. Can be passed more than once.",
)
@click.option(
    "--provider-directory-dataset-id",
    help="Exact current dataset required for one source-scoped provider-directory-partial refresh.",
)
@click.option(
    "--provider-directory-partial-scope",
    type=click.Choice(["latest-run", "all"], case_sensitive=False),
    help="Default provider-directory-partial scope; latest-run avoids unscoped full-source refreshes.",
)
@click.option(
    "--provider-directory-source-batch-size",
    type=int,
    help="Provider Directory source IDs per partial-refresh load unit; use 0 to disable source batching.",
)
def entity_address_unified(**options):
    """Materialize the unified entity-address dataset."""
    options["test_mode"] = options.pop("test")
    options["provider_directory_source_ids"] = list(options.pop("provider_directory_source_id"))
    for optional_key in ("reuse_stage", "reuse_raw_stage", "keep_raw_stage", "provider_directory_dataset_id"):
        if options[optional_key] is None:
            options.pop(optional_key)
    process._run(process.initiate_entity_address_unified(**options))


@click.command(help="Run OpenAddresses US geocode cache refresh and address archive backfill")
@click.option("--test", is_flag=True, help="Process a small OpenAddresses subset for a quick smoke run.")
@click.option(
    "--backfill-only", is_flag=True, help="Backfill archive coordinates from the existing local OpenAddresses cache."
)
@click.option(
    "--load-only", is_flag=True, help="Load OpenAddresses data into the stage table without publish/backfill."
)
@click.option("--publish-only", is_flag=True, help="Publish/backfill from an existing OpenAddresses stage table.")
@click.option("--resume-stage", is_flag=True, help="Reuse an existing stage table instead of dropping it before load.")
@click.option("--import-id", help="Override import id/date suffix for OpenAddresses stage tables.")
@click.option(
    "--local-file", "local_files", multiple=True, help="Local GeoJSON/GeoJSON.gz source file; may be repeated."
)
@click.option("--batch-size", type=int, help="Rows per OpenAddresses flush batch.")
@click.option("--source-concurrency", type=int, help="Number of OpenAddresses source files to load concurrently.")
@click.option("--max-files", type=int, help="Maximum OpenAddresses remote sources to process.")
@click.option("--start-index", type=int, help="One-based remote source index to start from.")
@click.option("--end-index", type=int, help="One-based remote source index to stop at.")
@click.option("--start-source", help="Remote source path to start from, such as us/ca/city.")
@click.option("--min-rows", type=int, help="Minimum staged rows required before publish in non-test mode.")
@click.option("--test-file-limit", type=int, help="Remote source file limit in test mode.")
@click.option("--test-row-limit", type=int, help="Rows per source file in test mode.")
@click.option("--backfill-state-code", help="State code for archive backfill sharding.")
@click.option("--backfill-zip-prefix", help="ZIP prefix for archive backfill sharding.")
@click.option("--backfill-concurrency", type=int, help="Number of archive backfill shards to process concurrently.")
@click.option("--backfill-zip-prefix-length", type=int, help="ZIP prefix length for automatic archive backfill shards.")
@click.option("--backfill-match-modes", help="Comma-separated archive backfill phases: exact,fuzzy,relaxed.")
@click.option(
    "--sharded-backfill/--no-sharded-backfill",
    default=True,
    show_default=True,
    help="Shard archive coordinate backfill by state and ZIP prefix.",
)
@click.option(
    "--zip-restore-concurrency", type=int, help="Number of OpenAddresses ZIP restore shards to process concurrently."
)
@click.option("--zip-restore-shards", type=int, help="Number of OpenAddresses ZIP recovery buckets to stage.")
def openaddresses(**options):
    """Refresh the US OpenAddresses cache and archive coordinates."""
    options["test_mode"] = options.pop("test")
    process._run(process.initiate_openaddresses(**options))


@click.command(help="Run one-time legacy address archive to canonical v2 migration")
@click.option("--dry-run", is_flag=True, help="Compute counts and verification queries without writing.")
@click.option("--legacy-table", default="address_archive", show_default=True, help="Legacy archive table name.")
@click.option("--archive-table", default="address_archive_v2", show_default=True, help="Canonical archive table name.")
@click.option(
    "--work-mem", default="512MB", show_default=True, help="PostgreSQL work_mem for the migration transaction."
)
@click.option(
    "--timeout", default="30min", show_default=True, help="PostgreSQL statement_timeout for migration statements."
)
@click.option(
    "--sample-limit", type=int, default=20, show_default=True, help="Sample rows retained in migration metrics."
)
@click.option("--enqueue", is_flag=True, help="Enqueue the migration on arq:AddressArchive instead of running inline.")
@click.option("--test", is_flag=True, help="Pass test mode through the controlled importer payload.")
def address_archive_v2_migrate(
    dry_run: bool,
    legacy_table: str,
    archive_table: str,
    work_mem: str,
    timeout: str,
    sample_limit: int,
    enqueue: bool,
    test: bool,
):
    """Migrate the legacy address archive to the canonical v2 schema."""
    process._run(
        process.initiate_address_archive_migration(
            dry_run=dry_run,
            legacy_table=legacy_table,
            archive_table=archive_table,
            work_mem=work_mem,
            timeout=timeout,
            sample_limit=sample_limit,
            enqueue=enqueue,
            test_mode=test,
        )
    )


@click.command(help="Render deterministic formatted addresses into the archive")
@click.option(
    "--batch-size",
    type=click.IntRange(1, 100_000),
    default=10_000,
    show_default=True,
)
@click.option("--enqueue", is_flag=True, help="Enqueue on arq:AddressArchive.")
def address_formatted_address(batch_size: int, enqueue: bool):
    """Materialize versioned address display labels offline."""
    result = process._run(
        process.run_address_formatted_address_command(
            batch_size=batch_size,
            enqueue=enqueue,
        )
    )
    if result is not None:
        click.echo(json.dumps(result, sort_keys=True, default=str))


@click.command(help="Discover or apply reviewed address aliases")
@click.option(
    "--alias-kind",
    type=click.Choice(
        ["numeric_grid_direction_v1", "evidence_gated_address_match_v1"],
        case_sensitive=True,
    ),
    default="numeric_grid_direction_v1",
    show_default=True,
)
@click.option(
    "--mode",
    type=click.Choice(["off", "shadow", "apply"], case_sensitive=False),
    default="off",
    show_default=True,
)
@click.option("--state-code", help="Optional two-letter pilot state scope.")
@click.option("--zip-prefix", help="Optional one-to-five digit pilot ZIP prefix.")
@click.option("--alias-run-id", help="Sealed shadow run UUID required by apply.")
@click.option(
    "--expected-candidate-sha256",
    help="Exact sealed candidate digest required by apply.",
)
@click.option("--reviewed-by", help="Operator identity recorded by apply.")
@click.option("--sample-limit", type=int, default=20, show_default=True)
@click.option("--timeout", default="10min", show_default=True)
@click.option("--enqueue", is_flag=True, help="Enqueue on arq:AddressArchive.")
def address_numeric_grid_alias(**option_values_by_name):
    """Run the reviewed address alias workflow."""
    result = process._run(
        process.initiate_address_numeric_grid_alias(
            **option_values_by_name,
        )
    )
    if result is not None:
        click.echo(json.dumps(result, sort_keys=True, default=str))


@click.command(help="Backfill strict source evidence for one alias shadow")
@click.option("--alias-run-id", required=True, help="Sealed shadow run UUID.")
@click.option(
    "--expected-candidate-sha256",
    required=True,
    help="Exact sealed candidate digest.",
)
@click.option("--reviewed-by", required=True, help="Operator identity for the backfill.")
@click.option(
    "--max-targets",
    type=click.IntRange(1, 10_000),
    default=256,
    show_default=True,
)
@click.option("--timeout", default="10min", show_default=True)
@click.option("--enqueue", is_flag=True, help="Enqueue on arq:AddressArchive.")
def address_strict_source_backfill(
    alias_run_id: str,
    expected_candidate_sha256: str,
    reviewed_by: str,
    max_targets: int,
    timeout: str,
    enqueue: bool,
):
    """Attest exact source evidence for reviewed numeric-grid targets."""
    result = process._run(
        process.run_address_strict_source_backfill_command(
            alias_run_id=alias_run_id,
            expected_candidate_sha256=expected_candidate_sha256,
            reviewed_by=reviewed_by,
            max_targets=max_targets,
            timeout=timeout,
            enqueue=enqueue,
        )
    )
    if result is not None:
        click.echo(json.dumps(result, sort_keys=True, default=str))


@click.command(help="Revoke one exact active numeric-grid address alias")
@click.option(
    "--alias-kind",
    type=click.Choice(
        ["numeric_grid_direction_v1", "evidence_gated_address_match_v1"],
        case_sensitive=True,
    ),
    default="numeric_grid_direction_v1",
    show_default=True,
)
@click.option("--source-address-key", required=True)
@click.option("--expected-target-address-key", required=True)
@click.option("--reason", required=True)
@click.option("--reviewed-by", required=True)
@click.option("--timeout", default="30s", show_default=True)
@click.option("--enqueue", is_flag=True, help="Enqueue on arq:AddressArchive.")
def address_numeric_grid_alias_revoke(
    source_address_key: str,
    expected_target_address_key: str,
    reason: str,
    reviewed_by: str,
    timeout: str,
    enqueue: bool,
    alias_kind: str,
):
    """Revoke an active alias without permitting un-revoke."""
    result = process._run(
        process.run_address_alias_revoke_command(
            source_address_key=source_address_key,
            expected_target_address_key=expected_target_address_key,
            reason=reason,
            reviewed_by=reviewed_by,
            timeout=timeout,
            enqueue=enqueue,
            alias_kind=alias_kind,
        )
    )
    if result is not None:
        click.echo(json.dumps(result, sort_keys=True, default=str))


@click.command(help="Run lightweight MRF payer/source discovery catalog import")
@click.option("--provider", help="Provider list: all or master-list.")
@click.option("--limit", type=int, help="Maximum deduped source candidates to process.")
@click.option("--source-entity-types", help="Comma-separated payer entity types to seed/check/crawl, for example tpa.")
@click.option("--source-payer-query", help="Case-insensitive payer-name substring for seed/check/crawl.")
@click.option("--dry-run", is_flag=True, help="Collect and dedupe candidates without writing catalog tables.")
@click.option("--check-urls", is_flag=True, help="Run lightweight HEAD checks for discovered URLs.")
@click.option("--crawl", is_flag=True, help="Fetch and parse TOC/index metadata only; never download full rate bodies.")
@click.option(
    "--probe-files", is_flag=True, help="Run HEAD probes for stored MRF body files and cache size/ETag/Last-Modified."
)
@click.option("--file-probe-limit", type=int, help="Maximum stored MRF body-file URLs to probe.")
@click.option("--file-probe-types", help="Comma-separated file types to probe. Defaults to in-network,allowed-amounts.")
@click.option(
    "--file-probe-entity-types", help="Comma-separated payer entity types to probe, for example tpa or network/tpa."
)
@click.option("--file-probe-payer-query", help="Case-insensitive payer-name substring for file probes.")
@click.option("--max-toc-bytes", type=int, help="Maximum TOC/index response bytes to fetch during discovery.")
@click.option(
    "--concurrency", type=int, default=None, help="Maximum concurrent URL checks/TOC fetches. Defaults to 10."
)
@click.option("--crawl-target-limit", type=int, help="Maximum resolved TOC targets to crawl after platform expansion.")
@click.option(
    "--test", is_flag=True, help="Use the local curated master list sample and avoid external network checks."
)
def mrf_source_discovery_command(**options):
    """Discover, crawl, and synchronize configured MRF sources."""
    options["test_mode"] = options.pop("test")
    for field_name in (
        "file_probe_limit",
        "max_toc_bytes",
        "concurrency",
        "crawl_target_limit",
    ):
        options[field_name] = options[field_name] or None
    process._run(process.initiate_mrf_source_discovery(**options))


@click.command(help="Refresh selected hospital price files or the complete registry")
@click.option(
    "--hospital-id",
    "hospital_ids",
    multiple=True,
    help="Stable hospital identifier to refresh; repeat for a selected batch.",
)
@click.option(
    "--all-hospitals",
    is_flag=True,
    help="Refresh every hospital in the checked-in registry.",
)
def hospital_prices(hospital_ids: tuple[str, ...], all_hospitals: bool):
    """Run a direct hospital-price refresh."""

    process._run(
        process.initiate_hospital_prices(
            hospital_ids=hospital_ids or None,
            all_hospitals=all_hospitals,
        )
    )


@click.command(help="Finish CMS Part D formulary + pharmacy network import for a queued run id")
@click.option("--import-id", required=True, help="Import id/date suffix used for the run.")
@click.option("--run-id", required=True, help="Run id emitted by `start partd-formulary-network`.")
@click.option("--test", is_flag=True, help="Use test DB suffix when finalizing.")
@click.option("--manifest-path", help="Unused; kept for command signature consistency.")
def partd_formulary_network_end(import_id: str, run_id: str, test: bool, manifest_path: str | None):
    """Finalize one queued Part D formulary-network import."""
    process._run(
        process.finish_partd_formulary_network(
            import_id=import_id,
            run_id=run_id,
            test_mode=test,
            manifest_path=manifest_path,
        )
    )


@click.command(help="Finish pharmacy-license import for a queued run id")
@click.option("--import-id", required=True, help="Import id/date suffix used for the run.")
@click.option("--run-id", required=True, help="Run id emitted by `start pharmacy-license`.")
@click.option("--test", is_flag=True, help="Use test DB suffix when finalizing.")
@click.option("--manifest-path", help="Unused; kept for command signature consistency.")
def pharmacy_license_end(import_id: str, run_id: str, test: bool, manifest_path: str | None):
    """Finalize one queued pharmacy-license import."""
    process._run(
        process.finish_pharmacy_license(
            import_id=import_id,
            run_id=run_id,
            test_mode=test,
            manifest_path=manifest_path,
        )
    )
