# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""ORM declarations for billing code catalogs, crosswalks, terminology synonyms, and clinical areas."""

import os

from sqlalchemy import TEXT, Boolean, Column, DateTime, Numeric, PrimaryKeyConstraint, String, text

from db.connection import Base
from db.json_mixin import JSONOutputMixin

__all__ = (
    "CodeCatalog",
    "CodeCrosswalk",
    "CodeSynonym",
    "TerminologySynonym",
    "ClinicalArea",
    "ClinicalAreaCondition",
    "ClinicalAreaTreatment",
)


class CodeCatalog(Base, JSONOutputMixin):
    __tablename__ = __main_table__ = "code_catalog"
    __table_args__ = (
        PrimaryKeyConstraint("code_system", "code"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["code_system", "code"]
    __my_additional_indexes__ = [
        {"index_elements": ("code", "code_system"), "name": "code_catalog_code_system_idx"},
        {"index_elements": ("code_system", "display_name"), "name": "code_catalog_system_display_idx"},
        {"index_elements": ("code_system", "lower(display_name)"), "name": "code_catalog_system_display_lower_idx"},
        {"index_elements": ("code_type", "code_system"), "name": "code_catalog_code_type_system_idx"},
        {"index_elements": ("lower(display_name)",), "name": "code_catalog_display_lower_idx"},
        {"index_elements": ("lower(short_description)",), "name": "code_catalog_short_description_lower_idx"},
        {"index_elements": ("source",), "name": "code_catalog_source_idx"},
        {"index_elements": ("code_system", "source"), "name": "code_catalog_system_source_idx"},
        {
            "index_elements": ("source", "code_system", "lower(display_name)"),
            "name": "code_catalog_source_system_display_lower_idx",
        },
        {"index_elements": ("code_type", "code_system", "code"), "name": "code_catalog_type_page_idx"},
    ]

    code_system = Column(String(32), nullable=False)
    code = Column(String(128), nullable=False)
    code_type = Column(String(32))
    display_name = Column(String)
    short_description = Column(String)
    long_description = Column(TEXT)
    is_active = Column(Boolean)
    source = Column(String(128))
    source_release = Column(String(64))
    source_attribution = Column(TEXT)
    updated_at = Column(DateTime)


class CodeCrosswalk(Base, JSONOutputMixin):
    __tablename__ = "code_crosswalk"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("from_system", "from_code", "to_system", "to_code"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["from_system", "from_code", "to_system", "to_code"]
    __my_additional_indexes__ = [
        {"index_elements": ("from_system", "from_code"), "name": "code_crosswalk_from_idx"},
        {"index_elements": ("to_system", "to_code"), "name": "code_crosswalk_to_idx"},
        {"index_elements": ("upper(from_system)", "upper(from_code)"), "name": "code_crosswalk_upper_from_idx"},
        {"index_elements": ("upper(to_system)", "upper(to_code)"), "name": "code_crosswalk_upper_to_idx"},
    ]

    from_system = Column(String(32), nullable=False)
    from_code = Column(String(128), nullable=False)
    to_system = Column(String(32), nullable=False)
    to_code = Column(String(128), nullable=False)
    match_type = Column(String(32))
    confidence = Column(Numeric(scale=4, precision=6, asdecimal=False, decimal_return_scale=None))
    source = Column(String(128))
    source_attribution = Column(TEXT)
    updated_at = Column(DateTime)


class CodeSynonym(Base, JSONOutputMixin):
    __tablename__ = "code_synonym"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("code_system", "code", "synonym", "term_type"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["code_system", "code", "synonym", "term_type"]
    __my_additional_indexes__ = [
        {"index_elements": ("code_system", "code"), "name": "code_synonym_code_idx"},
        {"index_elements": ("lower(synonym)",), "name": "code_synonym_lower_idx"},
        {"index_elements": ("source",), "name": "code_synonym_source_idx"},
    ]

    code_system = Column(String(32), nullable=False)
    code = Column(String(128), nullable=False)
    synonym = Column(String, nullable=False)
    term_type = Column(String(64), nullable=False)
    language = Column(String(16))
    source = Column(String(128), nullable=False)
    source_attribution = Column(TEXT)
    updated_at = Column(DateTime)


class TerminologySynonym(Base, JSONOutputMixin):
    __tablename__ = "terminology_synonym"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("domain", "term_key", "target_system", "target_code"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["domain", "term_key", "target_system", "target_code"]
    __my_additional_indexes__ = [
        {"index_elements": ("domain", "term_key"), "name": "terminology_synonym_domain_key_idx"},
        {"index_elements": ("domain", "lower(synonym)"), "name": "terminology_synonym_domain_synonym_lower_idx"},
        {"index_elements": ("target_system", "target_code"), "name": "terminology_synonym_target_idx"},
        {"index_elements": ("domain", "source"), "name": "terminology_synonym_domain_source_idx"},
        {"index_elements": ("domain", "is_broad"), "name": "terminology_synonym_domain_broad_idx"},
    ]

    domain = Column(String(32), nullable=False)
    term_key = Column(String, nullable=False)
    synonym = Column(String, nullable=False)
    term_type = Column(String(64), nullable=False)
    target_system = Column(String(32), nullable=False)
    target_code = Column(String(128), nullable=False)
    target_display = Column(String)
    canonical_term = Column(String)
    is_broad = Column(Boolean, nullable=False, server_default=text("false"))
    confidence = Column(Numeric(scale=4, precision=6, asdecimal=False, decimal_return_scale=None))
    source = Column(String(128), nullable=False)
    source_attribution = Column(TEXT)
    license_status = Column(String(64))
    metadata_json = Column(TEXT)
    updated_at = Column(DateTime)


class ClinicalArea(Base, JSONOutputMixin):
    __tablename__ = "clinical_area"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("clinical_area_id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["clinical_area_id"]
    __my_additional_indexes__ = [
        {"index_elements": ("lower(display_name)",), "name": "clinical_area_display_lower_idx"},
        {"index_elements": ("source",), "name": "clinical_area_source_idx"},
    ]

    clinical_area_id = Column(String(128), nullable=False)
    display_name = Column(String, nullable=False)
    description = Column(TEXT)
    anchor_system = Column(String(32))
    anchor_code = Column(String(128))
    source = Column(String(128), nullable=False)
    source_attribution = Column(TEXT)
    updated_at = Column(DateTime)


class ClinicalAreaCondition(Base, JSONOutputMixin):
    __tablename__ = "clinical_area_condition"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("clinical_area_id", "condition_system", "condition_code"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["clinical_area_id", "condition_system", "condition_code"]
    __my_additional_indexes__ = [
        {"index_elements": ("condition_system", "condition_code"), "name": "clinical_area_condition_code_idx"},
    ]

    clinical_area_id = Column(String(128), nullable=False)
    condition_system = Column(String(32), nullable=False)
    condition_code = Column(String(128), nullable=False)
    source = Column(String(128), nullable=False)
    updated_at = Column(DateTime)


class ClinicalAreaTreatment(Base, JSONOutputMixin):
    __tablename__ = "clinical_area_treatment"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("clinical_area_id", "treatment_system", "treatment_code"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["clinical_area_id", "treatment_system", "treatment_code"]
    __my_additional_indexes__ = [
        {"index_elements": ("treatment_system", "treatment_code"), "name": "clinical_area_treatment_code_idx"},
    ]

    clinical_area_id = Column(String(128), nullable=False)
    treatment_system = Column(String(32), nullable=False)
    treatment_code = Column(String(128), nullable=False)
    source = Column(String(128), nullable=False)
    updated_at = Column(DateTime)
