# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Keep protected registry ownership independent of source-table ownership."""

from db.schema import resolve_target_schema, validate_schema_identifier


def registry_schema():
    """Use a dedicated registry namespace when configured; preserve the existing default."""
    schema = resolve_target_schema(
        env_var="HLTHPRT_NETWORK_REGISTRY_SCHEMA",
        use_legacy_env=False,
        should_check_mismatch=False,
    )
    return validate_schema_identifier(schema, error_message="Registry schema identifier is invalid")
