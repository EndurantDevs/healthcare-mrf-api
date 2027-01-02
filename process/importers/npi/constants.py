# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Shared constants, errors, schema helpers, and runtime configuration for NPI imports."""

from __future__ import annotations

import hashlib
import os
import re
from dataclasses import dataclass
from typing import Any

from db.models import (
    NPIAddress,
    NPIData,
    NPIDataOtherIdentifier,
    NPIDataTaxonomy,
    NPIDataTaxonomyGroup,
    NPIPhoneStaffing,
)
from process.importers.npi.compat import npi_facade

latin_pattern = re.compile(r"[^\x00-\x7f]")

TEST_NPI_MAX_FILES = 1
TEST_NPI_ROWS = 1000
TEST_NPI_OTHER_ROWS = 500
TEST_NPI_SECONDARY_ROWS = 1000
NPI_QUEUE_NAME = "arq:NPI"
DEFAULT_NPI_MAX_PENDING_SAVE_TASKS = 4
DEFAULT_ADDRESS_CANON_NPI_SHARDS = 16
DEFAULT_ADDRESS_ARCHIVE_CUTOVER = False
DEFAULT_NPI_REQUIRE_NUCC = True
DEFAULT_NPI_REQUIRE_NUCC_IN_TEST = False
POSTGRES_IDENTIFIER_MAX_LENGTH = 63
POSTGRES_IDENTIFIER_RE = re.compile(r"[a-z_][a-z0-9_]{0,62}", flags=re.ASCII)
ADDRESS_KEY_MISMATCH_MESSAGE = "Stamped canonical address key does not match identity_key"

_NPPES_EVIDENCE_CONFIG_KEY = "_nppes_evidence_runtime_config"
_NPPES_EVIDENCE_RECEIPT_KEY = "_nppes_public_evidence_chain_receipt"
_NPPES_EVIDENCE_METRICS_KEY = "nppes_public_evidence"
_NPI_IMPORT_LEASE_KEY = "_npi_import_lease"
_NPI_IMPORT_LEASE_DOMAIN = "healthporta.npi-import-publish.v1"
_NPI_PRIOR_DATES_SNAPSHOT_KEY = "_npi_prior_dates_snapshot"
_NPI_PENDING_SAVE_TASKS_KEY = "_npi_pending_save_tasks"
_NPI_CONTROL_ATTEMPT_ID_KEY = "_control_attempt_id"
_NPI_CONTROL_ATTEMPT_STARTED_AT_KEY = "_control_attempt_started_at"
_NPI_CONTROL_TERMINAL_COMMITTED_KEY = "control_run_terminal_committed"
_NPI_CONTROL_COMMITTED_HEARTBEAT_AT_KEY = "_control_committed_heartbeat_at"
_NPI_CONTROL_COMMITTED_FINISHED_AT_KEY = "_control_committed_finished_at"
_NPI_CONTROL_COMMITTED_RESULT_KEY = "_control_committed_result"
_NPI_PRIVATE_SOURCE_FIELDS = frozenset({"employer_identification_number", "parent_organization_tin"})
_NPI_STAGING_CLASSES = (
    NPIData,
    NPIDataTaxonomyGroup,
    NPIDataOtherIdentifier,
    NPIDataTaxonomy,
    NPIAddress,
    NPIPhoneStaffing,
)


class NPIPrerequisiteError(RuntimeError):
    """Raised when a full NPI import would publish incomplete derived data."""


@dataclass(slots=True, repr=False)
class _NpiImportLease:
    manager: Any
    connection: Any
    backend_pid: int

    def __repr__(self) -> str:
        return "<npi-import-lease>"


def _postgres_identifier(value: object) -> str:
    if type(value) is not str or POSTGRES_IDENTIFIER_RE.fullmatch(value) is None:
        raise NPIPrerequisiteError("NPI database identifier is invalid")
    return value


def _runtime_db_schema() -> str:
    """Resolve the one schema shared by migrations and the NPI runtime."""
    runtime_schema = os.getenv("HLTHPRT_DB_SCHEMA")
    legacy_schema = os.getenv("DB_SCHEMA")
    if runtime_schema and legacy_schema and runtime_schema != legacy_schema:
        raise NPIPrerequisiteError("NPI database schema configuration conflicts")
    return _postgres_identifier(runtime_schema or legacy_schema or "mrf")


def _npi_staging_model(model: Any, import_date: str) -> Any:
    """Build the dated staging model for one canonical NPI model."""
    return npi_facade().make_class(model, import_date)


def _npi_input_relation(table: str, schema: str) -> str:
    """Name one shared NPI input relation in the runtime schema."""
    return f"{schema}.{table}"


async def _has_npi_input_table(table: str, schema: str) -> bool:
    """Check whether one shared NPI input relation exists."""
    return bool(await npi_facade().db.scalar(f"SELECT to_regclass('{schema}.{table}');"))


def _env_positive_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if not raw:
        return default
    try:
        parsed = int(raw)
        return parsed if parsed > 0 else default
    except TypeError, ValueError:
        return default


def _is_environment_enabled(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None or str(raw).strip() == "":
        return default
    return str(raw).strip().lower() in {"1", "true", "yes", "on"}


def _archived_identifier(name: str, suffix: str = "_old") -> str:
    candidate = f"{name}{suffix}"
    if len(candidate) <= POSTGRES_IDENTIFIER_MAX_LENGTH:
        return candidate
    digest = hashlib.sha1(name.encode("utf-8")).hexdigest()[:8]
    trim_to = max(1, POSTGRES_IDENTIFIER_MAX_LENGTH - len(suffix) - len(digest) - 1)
    return f"{name[:trim_to]}_{digest}{suffix}"


def _is_postgis_required_for_index(index: dict[str, Any]) -> bool:
    name = str(index.get("name") or "").lower()
    if name.startswith("geo_index_") or name.endswith("_geo_idx") or name == "geo_idx":
        return True
    elements = " ".join(str(element).lower() for element in index.get("index_elements") or ())
    return "st_makepoint" in elements or "geography" in elements


def _is_nucc_required_for_npi(context: dict[str, Any] | None = None) -> bool:
    active_context = context or {}
    if "require_nucc" in active_context and active_context["require_nucc"] is not None:
        return bool(active_context["require_nucc"])
    facade = npi_facade()
    if active_context.get("test_mode"):
        return bool(facade.DEFAULT_NPI_REQUIRE_NUCC_IN_TEST)
    return bool(facade.DEFAULT_NPI_REQUIRE_NUCC)


def is_test_mode(ctx: dict[str, Any]) -> bool:
    """Return whether the active NPI worker context is in test mode."""
    return bool(ctx.get("context", {}).get("test_mode"))
