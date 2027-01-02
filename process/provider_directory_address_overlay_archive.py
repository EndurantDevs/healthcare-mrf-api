# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Give every keyed overlay address an archive row: serving drops a key the archive lacks."""

ARCHIVE_TABLE = "address_archive_v2"
ADDRESS_COLUMNS_BY_FIELD = {
    "first_line": "first_line",
    "second_line": "second_line",
    "city": "city_name",
    "state": "state_name",
    "zip": "postal_code",
    "country": "country_code",
}
# One run may catch up a whole backlog, so each archive statement gets more than the resolver's 10 minutes.
RESOLVE_TIMEOUT = "60min"
# The Location archive's state rule: these stand for an unknown state.
JUNK_STATES_SQL = "'UN', 'XX', 'ZZ', 'NULL', 'N/A'"


def _is_archive_writable(fhir):
    """Admitted builds own every relation they write and prepare their own archive delta."""
    from process.provider_directory_cms_preparation import _ACTIVE as nonprofile_admission

    return (
        nonprofile_admission.get() is None
        and fhir._provider_directory_profile_capacity_admission() is None
        and ARCHIVE_TABLE not in fhir._PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES.get()
    )


def missing_addresses_sql(stage_ref, archive_ref, missing_ref):
    """Stage every address text whose overlay key has no archive row, under the Location archive's state rule."""
    state = "COALESCE(NULLIF(stage_row.state_name, ''), stage_row.state_code)"
    # The key stays empty so the resolver computes it: a copied row may carry an older ruleset's key.
    # Every text is staged, not one per key: such a copy can share its key with an address the current rules key apart.
    return f"""
        CREATE UNLOGGED TABLE {missing_ref} AS
        SELECT DISTINCT
               NULL::uuid AS address_key,
               stage_row.address_key AS overlay_address_key,
               stage_row.first_line,
               stage_row.second_line,
               stage_row.city_name,
               {state} AS state_name,
               stage_row.postal_code,
               COALESCE(NULLIF(stage_row.country_code, ''), 'US') AS country_code
          FROM {stage_ref} AS stage_row
         WHERE NOT EXISTS (
                SELECT 1 FROM {archive_ref} AS archived WHERE archived.address_key = stage_row.address_key
           )
           AND UPPER(BTRIM({state})) NOT IN ({JUNK_STATES_SQL});
    """


async def _stage_missing_addresses(fhir, stage_ref, archive_ref, missing_ref):
    from process import provider_directory_address_overlay_alias_fast as overlay_alias_fast
    from process import provider_directory_address_overlay_role_parallel as role_parallel

    statement = missing_addresses_sql(stage_ref, archive_ref, missing_ref)
    if (
        overlay_alias_fast._uses_real_database(fhir)
        and not overlay_alias_fast._has_outer_transaction(fhir)
        and not role_parallel._is_admitted_overlay_build(fhir)
    ):
        async with fhir.db.transaction():
            await fhir.db.status("SET LOCAL work_mem = '512MB';")
            await fhir.db.status("SET LOCAL max_parallel_workers_per_gather = 8;")
            return fhir._coerce_rowcount(await fhir.db.status(statement))
    return fhir._coerce_rowcount(await fhir.db.status(statement))


async def _has_archive_write_privileges(fhir, schema):
    """Require effective INSERT and UPDATE privileges on the archive before staging."""
    from process import provider_directory_address_overlay_alias_fast as overlay_alias_fast

    if not overlay_alias_fast._uses_real_database(fhir):
        return True
    archive_ref = fhir._qt(schema, ARCHIVE_TABLE)
    return bool(
        await fhir.db.scalar(
            "SELECT COALESCE(has_table_privilege(current_user, to_regclass(:archive_ref), 'INSERT'), false) "
            "AND COALESCE(has_table_privilege(current_user, to_regclass(:archive_ref), 'UPDATE'), false);",
            archive_ref=archive_ref,
        )
    )


async def archive_missing(fhir, schema, stage_ref):
    """Add the stage's keyed addresses the archive lacks, for every source in the stage."""
    if (
        not _is_archive_writable(fhir)
        or not await fhir._is_table_present(schema, ARCHIVE_TABLE)
        or not await _has_archive_write_privileges(fhir, schema)
    ):
        return {"skipped": True, "reason": "archive_not_writable"}
    await fhir.overlay_keys.report_step("adding missing addresses to the archive")
    missing_table = fhir._address_overlay_stage_table_name(fhir.overlay_keys._BUILD_SCOPE.get()[0])
    missing_ref = fhir._unscoped_qt(schema, missing_table)
    try:
        staged = await _stage_missing_addresses(fhir, stage_ref, fhir._qt(schema, ARCHIVE_TABLE), missing_ref)
        if not staged:
            return {"staged": 0, "inserted": 0}
        # The dataset fence is held as on the Location archive path: a moved dataset gets no archive rows from this build.
        async with fhir._provider_directory_active_artifact_dataset_transaction():
            # No strict lineage claim: these rows are overlay copies, not the source observation itself.
            stats = await fhir.resolve_into_archive(
                missing_table,
                ADDRESS_COLUMNS_BY_FIELD,
                source_bit=fhir.PROVIDER_DIRECTORY_ADDRESS_ARCHIVE_SOURCE_BIT,
                priority=fhir.PROVIDER_DIRECTORY_ADDRESS_ARCHIVE_PRIORITY,
                schema=schema,
                # The archive serving reads, whatever table the resolver defaults to.
                archive_table=ARCHIVE_TABLE,
                timeout=RESOLVE_TIMEOUT,
                # The overlay key was computed from the address as stored, so the stored ZIP is not restored.
                zip_restore_complete=True,
            )
            # The coordinate backfill finds its archive rows by the staged key.
            await fhir.db.status(f"UPDATE {missing_ref} SET address_key = overlay_address_key;")
            backfilled = await fhir._backfill_archive_openaddresses_coordinates(
                schema, missing_table, archive_table=ARCHIVE_TABLE
            )
        return {
            "staged": staged,
            "inserted": stats.inserted,
            "provenance_updates": stats.provenance_updates,
            # Without a current native canonicalizer the resolver falls back to the SQL rules with only a log line.
            "keys_computed_by": "rust" if stats.reason_buckets.get("canonical_materializer_rust") else "sql",
            "openaddresses_coordinate_backfill_rows": backfilled,
        }
    finally:
        await fhir._drop_address_overlay_stage_best_effort(missing_ref)
