# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Complete CMS bulk FHIR witnesses for one admitted dataset and release."""

from sqlalchemy import CheckConstraint, Column, ForeignKeyConstraint, PrimaryKeyConstraint, String
from sqlalchemy.dialects.postgresql import JSONB

from db.connection import Base
from db.schema import resolve_target_schema

__all__ = ("ProviderDirectoryCMSNPDResourceWitness",)

_SCHEMA = resolve_target_schema(use_legacy_env=False, should_check_mismatch=False)


class ProviderDirectoryCMSNPDResourceWitness(Base):
    """Raw source facts kept separate from the public normalized projection."""

    __runtime_schema_sync__ = False

    __tablename__ = "provider_directory_cms_npd_resource_witness"
    __table_args__ = (
        PrimaryKeyConstraint("dataset_id", "resource_type", "resource_id"),
        CheckConstraint("source_id = 'cms-npd'", name="cms_npd_witness_source_check"),
        CheckConstraint("release_id ~ '^[0-9a-f]{64}$'", name="cms_npd_witness_release_check"),
        CheckConstraint("raw_payload_sha256 ~ '^[0-9a-f]{64}$'", name="cms_npd_witness_raw_hash_check"),
        CheckConstraint("normalized_payload_hash ~ '^[0-9a-f]{64}$'", name="cms_npd_witness_normalized_hash_check"),
        {"schema": _SCHEMA, "info": {"managed_immutable_storage": True}},
    )

    dataset_id = Column(String(96), nullable=False)
    source_id = Column(String(64), nullable=False)
    release_id = Column(String(64), nullable=False)
    resource_type = Column(String(64), nullable=False)
    resource_id = Column(String(256), nullable=False)
    raw_payload_sha256 = Column(String(64), nullable=False)
    normalized_payload_hash = Column(String(64), nullable=False)
    raw_payload_json = Column(JSONB, nullable=False)
