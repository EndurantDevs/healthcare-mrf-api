# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Regression tests for splitting db/models/_legacy.py into domain modules."""

from __future__ import annotations

import ast
import importlib
import subprocess
import sys
from pathlib import Path

import pytest
from sqlalchemy import Column, Integer, MetaData, String, Table

import db.models as models
import db.models._legacy as legacy_models
from db.connection import Base
from db.json_mixin import JSONOutputMixin
from db.models.schema_helpers import (
    PTG2_DATABASE_SCHEMA,
    move_address_key_column_to_end,
    resolve_ptg2_database_schema,
)
from db.ptg2_v4_attempt_schema import (
    ATTEMPT_FENCE_TABLE,
    ATTEMPT_STAGE_RUN_INDEX,
    ATTEMPT_STAGE_TABLE,
    fence_table_elements,
    stage_table_elements,
)

REPO_ROOT = Path(__file__).resolve().parents[1]

DOMAIN_MODULES = (
    "db.models.addresses",
    "db.models.geo",
    "db.models.npi",
    "db.models.pharmacy",
    "db.models.plans",
    "db.models.pricing",
    "db.models.ptg_layouts",
    "db.models.ptg_maps",
    "db.models.ptg_serving",
    "db.models.ptg_snapshots",
    "db.models.terminology",
)

ADDRESS_KEY_TRAILING_MODELS = (
    "NPIAddress",
    "MRFAddress",
    "MRFAddressEvidence",
    "DoctorClinicianAddress",
    "ProviderEnrollmentFFS",
    "ProviderEnrollmentFFSAddress",
    "FacilityAnchor",
    "PharmacyLicenseRecordStage",
    "PharmacyLicenseRecord",
    "PharmacyLicenseRecordHistory",
    "PartDPharmacyActivity",
    "PartDPharmacyActivityStage",
    "EntityAddressUnified",
)

SHARED_COMPATIBILITY_EXPORTS = (
    ("JSONOutputMixin", JSONOutputMixin),
    ("ATTEMPT_FENCE_TABLE", ATTEMPT_FENCE_TABLE),
    ("ATTEMPT_STAGE_RUN_INDEX", ATTEMPT_STAGE_RUN_INDEX),
    ("ATTEMPT_STAGE_TABLE", ATTEMPT_STAGE_TABLE),
    ("fence_table_elements", fence_table_elements),
    ("stage_table_elements", stage_table_elements),
)


def test_models_init_uses_explicit_imports_and_all() -> None:
    """db/models/__init__.py must define explicit __all__ with zero wildcard imports."""
    init_path = REPO_ROOT / "db" / "models" / "__init__.py"
    tree = ast.parse(init_path.read_text(encoding="utf-8"))
    wildcards = [
        node.module
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and any(alias.name == "*" for alias in node.names)
    ]
    assert wildcards == []
    assert isinstance(models.__all__, tuple)
    assert len(models.__all__) == len(set(models.__all__))
    for exported_name in models.__all__:
        assert hasattr(models, exported_name), f"missing exported symbol {exported_name}"
    for symbol_name, expected_symbol in SHARED_COMPATIBILITY_EXPORTS:
        assert symbol_name in models.__all__
        assert getattr(models, symbol_name) is expected_symbol
        assert getattr(legacy_models, symbol_name) is expected_symbol


def test_importing_db_models_does_not_load_legacy_shim() -> None:
    """Importing db.models in a fresh interpreter must not re-entrantly import _legacy."""
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys, db.models; assert 'db.models._legacy' not in sys.modules",
        ],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr


def test_legacy_module_is_thin_reexport_shim_with_identical_classes() -> None:
    """db/models/_legacy.py must contain only re-exports and preserve class identity."""
    legacy_path = REPO_ROOT / "db" / "models" / "_legacy.py"
    legacy_text = legacy_path.read_text(encoding="utf-8")
    assert len(legacy_text.splitlines()) < 500
    legacy_tree = ast.parse(legacy_text)
    defined_nodes = [
        node.name
        for node in legacy_tree.body
        if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
    ]
    assert defined_nodes == []
    assert legacy_models._PTG2_DATABASE_SCHEMA is PTG2_DATABASE_SCHEMA
    assert legacy_models._resolve_ptg2_database_schema is resolve_ptg2_database_schema
    assert legacy_models._move_address_key_column_to_end is move_address_key_column_to_end
    for module_name in DOMAIN_MODULES:
        domain_module = importlib.import_module(module_name)
        exported_names = getattr(domain_module, "__all__", ())
        assert exported_names, f"{module_name} must declare non-empty __all__"
        for symbol_name in exported_names:
            domain_symbol = getattr(domain_module, symbol_name)
            assert getattr(models, symbol_name) is domain_symbol
            assert getattr(legacy_models, symbol_name) is domain_symbol


def test_address_key_column_stays_trailing_on_reordered_models() -> None:
    """Models relying on trailing address_key ordering keep address_key last."""
    for model_name in ADDRESS_KEY_TRAILING_MODELS:
        model_class = getattr(models, model_name)
        column_names = list(model_class.__table__.c.keys())
        assert column_names[-1] == "address_key", f"{model_name} last column is {column_names[-1]!r}"


def test_base_metadata_registers_every_exported_concrete_model() -> None:
    """Every concrete ORM model exported by db.models is registered on Base.metadata."""
    registered_tables = set(Base.metadata.tables.values())
    concrete_models = [
        getattr(models, name)
        for name in models.__all__
        if isinstance(getattr(models, name), type)
        and issubclass(getattr(models, name), Base)
        and getattr(models, name) is not Base
        and getattr(getattr(models, name), "__table__", None) is not None
    ]
    assert len(concrete_models) >= 400
    for model_class in concrete_models:
        assert model_class.__table__ in registered_tables, f"{model_class.__name__} missing from Base.metadata"


def test_resolve_ptg2_database_schema_env_precedence(monkeypatch: pytest.MonkeyPatch) -> None:
    """Schema resolution honors HLTHPRT_DB_SCHEMA, DB_SCHEMA fallback, and conflict refusal."""
    monkeypatch.delenv("HLTHPRT_DB_SCHEMA", raising=False)
    monkeypatch.delenv("DB_SCHEMA", raising=False)
    assert resolve_ptg2_database_schema() == "mrf"

    monkeypatch.setenv("DB_SCHEMA", "legacy_only")
    assert resolve_ptg2_database_schema() == "legacy_only"

    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "legacy_only")
    assert resolve_ptg2_database_schema() == "legacy_only"

    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "runtime_override")
    with pytest.raises(RuntimeError, match="must identify the same schema"):
        resolve_ptg2_database_schema()


def test_move_address_key_column_to_end_reorders_and_is_idempotent() -> None:
    """move_address_key_column_to_end moves address_key once and ignores unrelated objects."""
    move_address_key_column_to_end(object())

    metadata = MetaData()
    no_key_table = Table("no_key_sample", metadata, Column("id", Integer), Column("label", String))

    class NoKeyModel:
        __table__ = no_key_table

    move_address_key_column_to_end(NoKeyModel)
    assert list(no_key_table.c.keys()) == ["id", "label"]

    reordered_table = Table(
        "address_key_sample",
        metadata,
        Column("address_key", String),
        Column("id", Integer),
        Column("label", String),
    )

    class ReorderedModel:
        __table__ = reordered_table

    move_address_key_column_to_end(ReorderedModel)
    assert list(reordered_table.c.keys()) == ["id", "label", "address_key"]
    move_address_key_column_to_end(ReorderedModel)
    assert list(reordered_table.c.keys()) == ["id", "label", "address_key"]
