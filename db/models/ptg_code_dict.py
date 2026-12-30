# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""ORM declarations for the global content-addressed PTG code dictionary."""

from __future__ import annotations

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    Column,
    DateTime,
    Identity,
    Index,
    Integer,
    LargeBinary,
    PrimaryKeyConstraint,
    Text,
    UniqueConstraint,
    text,
)

from db.connection import Base
from db.models.schema_helpers import PTG2_DATABASE_SCHEMA as _PTG2_DATABASE_SCHEMA

__all__ = (
    "PTG2CodeToken",
    "PTG2CodeDict",
    "PTG2SnapshotCodeScope",
    "PTG2SnapshotCodeMap",
)


class PTG2CodeToken(Base):
    """Distinct (reported_code_system, reported_code) token for O(1) snapshot code filtering."""

    __tablename__ = "ptg2_code_token"
    __main_table__ = __tablename__
    __runtime_schema_sync__ = False
    __table_args__ = (
        PrimaryKeyConstraint("code_token_id", name="ptg2_code_token_pkey"),
        UniqueConstraint(
            "reported_code_system",
            "reported_code",
            name="ptg2_code_token_pair_key",
            postgresql_nulls_not_distinct=True,
        ),
        {"schema": _PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )

    code_token_id = Column(Integer, Identity(always=False), nullable=False)
    reported_code_system = Column(Text, nullable=True)
    reported_code = Column(Text, nullable=True)


class PTG2CodeDict(Base):
    """Global content-addressed procedure code metadata tuple stored once across all snapshots."""

    __tablename__ = "ptg2_code_dict"
    __main_table__ = __tablename__
    __runtime_schema_sync__ = False
    __table_args__ = (
        PrimaryKeyConstraint("code_dict_id", name="ptg2_code_dict_pkey"),
        UniqueConstraint("content_sha256", name="ptg2_code_dict_content_sha256_key"),
        CheckConstraint("octet_length(content_sha256) = 32", name="ptg2_code_dict_content_sha256_check"),
        CheckConstraint("code_token_id > 0", name="ptg2_code_dict_code_token_id_check"),
        {"schema": _PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )

    code_dict_id = Column(Integer, Identity(always=False), nullable=False)
    content_sha256 = Column(LargeBinary, nullable=False)
    code_token_id = Column(Integer, nullable=False)
    reported_code_system = Column(Text, nullable=True)
    reported_code = Column(Text, nullable=True)
    negotiation_arrangement = Column(Text, nullable=True)
    billing_code_type_version = Column(Text, nullable=True)
    source_name = Column(Text, nullable=True)
    source_description = Column(Text, nullable=True)


class PTG2SnapshotCodeScope(Base):
    """Per-snapshot atomic publication header and constant coverage_scope_id for code mappings."""

    __tablename__ = "ptg2_snapshot_code_scope"
    __main_table__ = __tablename__
    __runtime_schema_sync__ = False
    __table_args__ = (
        PrimaryKeyConstraint("snapshot_key", name="ptg2_snapshot_code_scope_pkey"),
        CheckConstraint(
            "octet_length(coverage_scope_id) = 32", name="ptg2_snapshot_code_scope_coverage_scope_id_check"
        ),
        CheckConstraint("code_count >= 0", name="ptg2_snapshot_code_scope_code_count_check"),
        CheckConstraint("serving_rate_count >= 0", name="ptg2_snapshot_code_scope_rate_count_check"),
        {"schema": _PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )

    snapshot_key = Column(BigInteger, nullable=False)
    coverage_scope_id = Column(LargeBinary, nullable=False)
    code_count = Column(Integer, nullable=False)
    serving_rate_count = Column(BigInteger, nullable=False)
    created_at = Column(DateTime(timezone=True), nullable=False, server_default=text("now()"))


class PTG2SnapshotCodeMap(Base):
    """Compact fixed-width integer mapping from (snapshot_key, code_key) to global ptg2_code_dict."""

    __tablename__ = "ptg2_snapshot_code_map"
    __main_table__ = __tablename__
    __runtime_schema_sync__ = False
    __table_args__ = (
        PrimaryKeyConstraint("snapshot_key", "code_key", name="ptg2_snapshot_code_map_pkey"),
        CheckConstraint("code_key >= 0", name="ptg2_snapshot_code_map_code_key_check"),
        CheckConstraint("code_dict_id > 0", name="ptg2_snapshot_code_map_code_dict_id_check"),
        CheckConstraint("code_token_id > 0", name="ptg2_snapshot_code_map_code_token_id_check"),
        CheckConstraint("rate_count >= 0", name="ptg2_snapshot_code_map_rate_count_check"),
        Index(
            "ptg2_snapshot_code_map_token_idx",
            "snapshot_key",
            "code_token_id",
            postgresql_include=["code_key", "code_dict_id", "rate_count"],
        ),
        {"schema": _PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )

    snapshot_key = Column(BigInteger, nullable=False)
    code_key = Column(Integer, nullable=False)
    code_dict_id = Column(Integer, nullable=False)
    rate_count = Column(BigInteger, nullable=False)
    code_token_id = Column(Integer, nullable=False)
