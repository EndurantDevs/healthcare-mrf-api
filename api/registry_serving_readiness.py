# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Read-only serving coherence and least-privilege reader verification."""

from __future__ import annotations

import asyncpg
from sqlalchemy.exc import SQLAlchemyError

from api.network_read_execution import _read_driver
from api.provider_directory_entities_contract import DirectoryReadError
from api.provider_profile_network_read import _profile_fhir_recipes, _RetainedProfileUnavailable
from api.provider_profile_snapshot import provider_profile_read_snapshot
from process.network_address_projection import _identifier
from process.network_serving_read import resolve_network_serving_manifest
from process.registry_network_catalog_read import RegistryNetworkCatalogError
from process.registry_source_recipe_store import RegistrySourceRecipeError

_READER_PRIVILEGE_TABLES = (
    "npi",
    "nucc_taxonomy",
    "terminology_synonym",
    "provider_directory_profile",
    "provider_directory_profile_serving_generation",
)


class RegistryServingReadinessError(RuntimeError):
    """Sanitized serving readiness failure with a fixed machine-readable code."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


async def _verify_reader_table_privileges(driver, schema: str) -> None:
    """Fail closed if any required serving table is absent or lacks SELECT for the active reader role."""
    for table_name in _READER_PRIVILEGE_TABLES:
        qualified = f"{_identifier(schema)}.{_identifier(table_name)}"
        row = await driver.fetchrow(
            "SELECT to_regclass($1) IS NOT NULL AS present, "
            "CASE WHEN to_regclass($1) IS NOT NULL "
            "THEN pg_catalog.has_table_privilege(current_user, to_regclass($1), 'SELECT') "
            "ELSE false END AS readable",
            qualified,
        )
        if row is None or not row["present"]:
            raise RegistryServingReadinessError("network_catalog_unavailable")
        if not row["readable"]:
            raise RegistryServingReadinessError("reader_privilege_missing")


async def _verify_profile_source_coherence(driver, schema: str, manifest) -> None:
    """Verify every published profile source_vector_json entry is retained by the pinned manifest."""
    table_ref = f"{_identifier(schema)}.provider_directory_profile_serving_generation"
    row = await driver.fetchrow(f"SELECT source_vector_json FROM {table_ref} WHERE singleton_key = 'global'")
    if row is None or row["source_vector_json"] is None:
        return
    source_vector = row["source_vector_json"]
    if type(source_vector) is not list:
        raise RegistryServingReadinessError("profile_source_unretained")
    try:
        _fhir_recipes, retained_source_ids = await _profile_fhir_recipes(driver, manifest)
    except _RetainedProfileUnavailable as error:
        raise RegistryServingReadinessError("profile_source_unretained") from error
    for descriptor in source_vector:
        if (
            type(descriptor) is not dict
            or type(descriptor.get("source_id")) is not str
            or descriptor["source_id"] not in retained_source_ids
        ):
            raise RegistryServingReadinessError("profile_source_unretained")


async def check_registry_serving_readiness() -> dict[str, str]:
    """Run an O(1) read-only check as the serving reader role; never return PII or raw errors."""
    from api.endpoint import npi as provider

    schema = provider._runtime_db_schema()
    try:
        async with provider_profile_read_snapshot(provider.db, schema, include_detail=False) as session:
            driver = await _read_driver(session)
            await _verify_reader_table_privileges(driver, schema)
            manifest = await resolve_network_serving_manifest(driver, api_read=True)
            await _verify_profile_source_coherence(driver, schema, manifest)
            return {
                "status": "OK",
                "network_generation": str(manifest.generation_id),
                "approved_custom_revision": str(manifest.approved_custom_revision),
                "reader_privileges": "OK",
                "profile_source_coherence": "OK",
            }
    except RegistryServingReadinessError:
        raise
    except (
        DirectoryReadError,
        RegistryNetworkCatalogError,
        RegistrySourceRecipeError,
        asyncpg.PostgresError,
        SQLAlchemyError,
        ValueError,
        TypeError,
        KeyError,
    ) as error:
        raise RegistryServingReadinessError("network_catalog_unavailable") from error
