# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Bounded dataset selection for Provider Directory source scopes."""

from sqlalchemy import (
    TIMESTAMP,
    Integer,
    String,
    and_,
    any_,
    case,
    cast,
    column,
    func,
    literal_column,
    or_,
    select,
    true,
    values,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB

from db.models import ProviderDirectoryEndpointDataset, ProviderDirectorySource, db
from process.provider_directory_admission_seal import (
    ADMISSION_KIND_GENERIC,
    ADMISSION_KIND_UHC_CANONICAL,
    ADMISSION_SEAL_VERSION,
)
from process.provider_directory_fhir_subset_identity import (
    CONFIGURED_ENDPOINT_ID_METADATA_FIELD,
)
from process.provider_directory_validated_publication_contract import (
    ProviderDirectoryDatasetIdentity,
)


def named_source_dataset_records(records, editions):
    """Overlay current logical headers while keeping newer validated candidates."""
    endpoints = {edition.endpoint_id for edition in editions}
    return [
        record
        for record in records
        if not (record.get("endpoint_id") in endpoints and record.get("is_current") is True)
    ] + [
        {
            **edition.header,
            "publication_metadata": edition.header["publication_metadata_json"],
            "current_source_ids": edition.source_ids,
            "last_probed_at": getattr(edition, "last_probed_at", None),
        }
        for edition in editions
    ]


def _source_endpoint_id(source_model, *, current_published_only):
    """Keep Profile reads on the serving alias while finding new candidates."""

    if current_published_only:
        return source_model.endpoint_id
    configured_endpoint_id = func.nullif(
        cast(source_model.metadata_json, JSONB).op("->>")(CONFIGURED_ENDPOINT_ID_METADATA_FIELD),
        "",
    )
    return func.coalesce(configured_endpoint_id, source_model.endpoint_id)


def _catalog_publication_metadata(dataset_model):
    """Return compact admitted metadata without opening the raw proof JSON."""

    admitted = and_(
        dataset_model.content_proof_admission_version == ADMISSION_SEAL_VERSION,
        dataset_model.content_proof_admission_kind.in_((ADMISSION_KIND_GENERIC, ADMISSION_KIND_UHC_CANONICAL)),
        dataset_model.content_proof_admission_sha256.op("~")(r"^[0-9a-f]{64}$"),
        func.jsonb_typeof(dataset_model.publication_metadata_summary_json) == "object",
    )
    return case(
        (admitted, dataset_model.publication_metadata_summary_json),
        else_=cast(None, JSONB),
    )


def _exact_source_scope_predicate(publication_metadata, source_ids):
    metadata_source_ids = publication_metadata.op("->")("source_ids")
    requested_source_ids = func.to_jsonb(source_ids)
    return and_(
        case(
            (func.jsonb_typeof(metadata_source_ids) == "array", func.jsonb_array_length(metadata_source_ids)),
            else_=-1,
        )
        == func.cardinality(source_ids),
        metadata_source_ids.op("@>")(requested_source_ids),
        requested_source_ids.op("@>")(metadata_source_ids),
    )


def _sealed_dataset_predicate(dataset_model):
    """Return the accepted states for the latest source-local outcome."""

    return or_(
        and_(
            dataset_model.status == "validated",
            dataset_model.is_current.is_(False),
            dataset_model.validated_at.is_not(None),
            dataset_model.published_at.is_(None),
            dataset_model.superseded_at.is_(None),
        ),
        and_(
            dataset_model.status.in_(("published", "superseded")),
            dataset_model.is_current == (dataset_model.status == "published"),
            dataset_model.published_at.is_not(None),
            dataset_model.superseded_at.is_not(None) == (dataset_model.status == "superseded"),
        ),
    )


def _current_published_dataset_predicate(dataset_model):
    """Match the authoritative dataset state used by Profile selection."""

    return and_(
        dataset_model.status == "published",
        dataset_model.is_current.is_(True),
        dataset_model.published_at.is_not(None),
        dataset_model.superseded_at.is_(None),
    )


def _scope_publication_metadata(
    dataset_model,
    source_model,
    source_ids,
    other_profile_source_ids,
    *,
    current_published_only,
):
    admitted_metadata = _catalog_publication_metadata(dataset_model)
    if not current_published_only:
        return admitted_metadata
    unsealed_legacy_current = and_(
        dataset_model.publication_metadata_summary_json.is_(None),
        dataset_model.publication_metadata_sha256.is_(None),
        dataset_model.content_proof_admission_version.is_(None),
        dataset_model.content_proof_admission_kind.is_(None),
        dataset_model.content_proof_admission_sha256.is_(None),
        dataset_model.content_proof_resource_types.is_(None),
        ~select(source_model.source_id)
        .where(
            source_model.endpoint_id == dataset_model.endpoint_id,
            source_model.source_id == any_(other_profile_source_ids),
        )
        .correlate_except(source_model)
        .exists(),
    )
    return case(
        (func.jsonb_typeof(admitted_metadata) == "object", admitted_metadata),
        (
            unsealed_legacy_current,
            func.jsonb_build_object("source_ids", func.to_jsonb(source_ids)),
        ),
        else_=cast(None, JSONB),
    )


def _bound_source_endpoint_ids(source_ids, *, current_published_only):
    """Require every requested source alias to share one endpoint."""
    source_model = ProviderDirectorySource
    endpoint_id = _source_endpoint_id(source_model, current_published_only=current_published_only)
    return (
        select(endpoint_id)
        .where(source_model.source_id == any_(source_ids), endpoint_id.is_not(None))
        .group_by(endpoint_id)
        .having(func.count(source_model.source_id) == func.cardinality(source_ids))
        .correlate_except(source_model)
    )


def _source_scope_dataset_statement(
    source_ids,
    current_source_ids,
    last_probed_at,
    *,
    current_published_only=False,
    other_profile_source_ids=(),
):
    """Select one bounded dataset while retaining valid legacy incumbents."""
    dataset_model, source_model = ProviderDirectoryEndpointDataset, ProviderDirectorySource
    publication_metadata = _scope_publication_metadata(
        dataset_model,
        source_model,
        source_ids,
        other_profile_source_ids,
        current_published_only=current_published_only,
    )
    catalog_metadata = (
        select(publication_metadata.label("publication_metadata")).correlate_except().lateral("catalog_metadata")
    )
    publication_metadata = catalog_metadata.c.publication_metadata
    return (
        select(
            dataset_model.endpoint_id.label("endpoint_id"),
            dataset_model.dataset_id.label("dataset_id"),
            dataset_model.acquisition_root_run_id.label("acquisition_root_run_id"),
            dataset_model.previous_dataset_id.label("previous_dataset_id"),
            dataset_model.dataset_hash.label("dataset_hash"),
            dataset_model.status.label("status"),
            dataset_model.is_current.label("is_current"),
            dataset_model.validated_at.label("validated_at"),
            dataset_model.published_at.label("published_at"),
            dataset_model.superseded_at.label("superseded_at"),
            dataset_model.resource_count.label("resource_count"),
            publication_metadata.label("publication_metadata"),
            current_source_ids.label("current_source_ids"),
            last_probed_at.label("last_probed_at"),
        )
        .join(catalog_metadata, true())
        .where(
            dataset_model.endpoint_id.in_(
                _bound_source_endpoint_ids(source_ids, current_published_only=current_published_only)
            ),
            _exact_source_scope_predicate(publication_metadata, source_ids),
            dataset_model.resource_count >= 0,
            _current_published_dataset_predicate(dataset_model)
            if current_published_only
            else _sealed_dataset_predicate(dataset_model),
        )
        .order_by(
            func.coalesce(
                dataset_model.published_at,
                dataset_model.validated_at,
            ).desc(),
            dataset_model.dataset_id.desc(),
            dataset_model.endpoint_id.desc(),
        )
        .limit(1)
    )


def _endpoint_last_probed_at_subquery(dataset_model, source_model, *, current_published_only):
    """Read max(last_probed_at) via JSONB projection so pre-upgrade source tables remain readable."""
    probed_source = source_model.__table__.alias("probed_source")
    probed_endpoint_id = _source_endpoint_id(
        probed_source.c,
        current_published_only=current_published_only,
    )
    probed_timestamp = cast(
        func.nullif(func.to_jsonb(literal_column("probed_source")).op("->>")("last_probed_at"), ""),
        TIMESTAMP,
    )
    return (
        select(func.max(probed_timestamp))
        .select_from(probed_source)
        .where(probed_endpoint_id == dataset_model.endpoint_id)
        .correlate(dataset_model)
        .scalar_subquery()
    )


def _source_local_dataset_statement(
    source_id_groups,
    *,
    current_published_only=False,
):
    """Build the bounded source-local dataset selection statement across requested source groups."""
    dataset_model = ProviderDirectoryEndpointDataset
    source_model = ProviderDirectorySource
    source_endpoint_id = _source_endpoint_id(
        source_model,
        current_published_only=current_published_only,
    )
    current_source_ids = (
        select(func.array_agg(source_model.source_id))
        .where(source_endpoint_id == dataset_model.endpoint_id)
        .correlate(dataset_model)
        .scalar_subquery()
    )
    last_probed_at = _endpoint_last_probed_at_subquery(
        dataset_model,
        source_model,
        current_published_only=current_published_only,
    )
    profile_source_ids = {source_id for source_ids in source_id_groups for source_id in source_ids}
    if len(source_id_groups) == 1:
        return _source_scope_dataset_statement(
            cast(list(next(iter(source_id_groups))), ARRAY(String)),
            current_source_ids,
            last_probed_at,
            current_published_only=current_published_only,
            other_profile_source_ids=cast([], ARRAY(String)),
        )
    source_scopes = values(
        column("scope_order", Integer),
        column("source_ids", ARRAY(String)),
        column("other_profile_source_ids", ARRAY(String)),
        name="source_scopes",
    ).data(
        [
            (scope_order, list(source_ids), sorted(profile_source_ids.difference(source_ids)))
            for scope_order, source_ids in enumerate(sorted(source_id_groups))
        ]
    )
    selected_dataset = (
        _source_scope_dataset_statement(
            source_scopes.c.source_ids,
            current_source_ids,
            last_probed_at,
            current_published_only=current_published_only,
            other_profile_source_ids=source_scopes.c.other_profile_source_ids,
        )
        .correlate(source_scopes)
        .lateral("selected_dataset")
    )
    return (
        select(*selected_dataset.c)
        .select_from(source_scopes.join(selected_dataset, true()))
        .order_by(source_scopes.c.scope_order)
    )


def _source_local_current_published_dataset_statement(source_id_groups):
    """Select one bounded current published dataset per exact source scope."""

    return _source_local_dataset_statement(
        source_id_groups,
        current_published_only=True,
    )


def _current_dataset_identity_statement(dataset_ids):
    """Select only the scalar CAS identity of exact current datasets."""

    dataset_model = ProviderDirectoryEndpointDataset
    return select(
        dataset_model.endpoint_id,
        dataset_model.dataset_id,
        dataset_model.acquisition_root_run_id,
        dataset_model.dataset_hash,
        dataset_model.status,
        dataset_model.is_current,
        dataset_model.published_at,
        dataset_model.superseded_at,
    ).where(
        dataset_model.dataset_id.in_(sorted(dataset_ids)),
        _current_published_dataset_predicate(dataset_model),
    )


async def _current_dataset_identities_by_id(dataset_ids, editions=()):
    """Read exact current identities and recheck their serving state."""

    if not dataset_ids:
        return {}
    query_result = await db.execute(_current_dataset_identity_statement(dataset_ids))
    identities_by_id = {}
    for dataset_record in named_source_dataset_records(query_result.mappings().all(), editions):
        if dataset_record.get("dataset_id") not in dataset_ids:
            continue
        try:
            identity = ProviderDirectoryDatasetIdentity.from_payload(
                {
                    "endpoint_id": dataset_record.get("endpoint_id"),
                    "dataset_id": dataset_record.get("dataset_id"),
                    "dataset_hash": dataset_record.get("dataset_hash"),
                    "acquisition_root_run_id": dataset_record.get("acquisition_root_run_id"),
                }
            )
        except ValueError:
            continue
        if (
            identity is not None
            and dataset_record.get("status") == "published"
            and dataset_record.get("is_current") is True
            and dataset_record.get("published_at") is not None
            and dataset_record.get("superseded_at") is None
        ):
            identities_by_id[identity.dataset_id] = identity
    return identities_by_id


def _dataset_identity(dataset):
    """Parse one selected dataset's scalar CAS identity."""

    if dataset is None:
        return None
    try:
        return ProviderDirectoryDatasetIdentity.from_payload(
            {
                "endpoint_id": dataset.endpoint_id,
                "dataset_id": dataset.dataset_id,
                "dataset_hash": dataset.dataset_hash,
                "acquisition_root_run_id": dataset.acquisition_root_run_id,
            }
        )
    except ValueError:
        return None
