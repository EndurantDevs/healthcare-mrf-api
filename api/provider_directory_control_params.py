# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Pre-admission validation for proof-bearing Provider Directory operations."""

from process.provider_directory_profile_selection_contract import ProviderDirectoryProfileSelectionError

_INCOMPATIBLE_FORCE_REIMPORT_FLAGS = (
    "seed_only",
    "publish_artifacts_only",
    "dataset_followup_only",
    "dataset_rehydrate_only",
    "canonical_backfill_only",
    "contact_backfill_only",
)


def _validate_force_reimport(importer, params):
    """Require strict boolean typing and live acquisition scope for force_reimport."""
    if "force_reimport" not in params:
        return
    if importer != "provider-directory-fhir":
        raise ValueError("force_reimport_requires_provider_directory_importer")
    raw_flag = params["force_reimport"]
    if type(raw_flag) is not bool:
        raise ValueError("provider_directory_force_reimport_invalid")
    if raw_flag and (
        not bool(params.get("import_resources"))
        or any(params.get(flag_name) for flag_name in _INCOMPATIBLE_FORCE_REIMPORT_FLAGS)
        or "rooted_graph" in params
        or "import_completion" in params
    ):
        raise ValueError("provider_directory_force_reimport_scope_invalid")


def validate_provider_directory_params(importer, params, *, profile_validator):
    """Validate exact rooted work and preserve existing Profile proof handling."""
    _validate_force_reimport(importer, params)
    if "rooted_graph" in params:
        if importer != "provider-directory-fhir":
            raise ValueError("rooted_graph_requires_provider_directory_importer")
        from process.provider_directory_rooted_graph_worker import validated_rooted_graph_task

        validated_rooted_graph_task(params)
    if importer != "provider-directory-fhir" or not any(
        name in params
        for name in (
            "provider_directory_profile_contract_id",
            "provider_directory_profile_generation",
            "provider_directory_profile_selection_attestation",
        )
    ):
        return
    try:
        profile_validator(params)
    except ProviderDirectoryProfileSelectionError as error:
        raise ValueError(str(error)) from error
