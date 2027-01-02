# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Shared constants and scalar normalization helpers for MRF initial imports."""

from __future__ import annotations

import datetime
import os
import re
from typing import Any
from urllib.parse import urlparse

from dateutil.parser import parse as parse_date

from db.models import (
    ImportLog,
    Issuer,
    MRFAddress,
    MRFAddressEvidence,
    Plan,
    PlanBenefitsMarketplace,
    PlanDrugRaw,
    PlanDrugStats,
    PlanDrugTierStats,
    PlanFormulary,
    PlanNetworkTierRaw,
    PlanNPIRaw,
    PlanTransparency,
)
from process.ext.utils import log_error
from process.importers.mrf_initial.compat import initial_logger, initial_override

TEST_PLAN_TRANSPARENCY_ROWS = 25
TEST_UNKNOWN_STATE_ROWS = 50
TEST_PLAN_URLS = 2
TEST_PROVIDER_URLS = 2
TEST_FORMULARY_URLS = 2
TEST_PLAN_RECORDS = 30
TEST_PROVIDER_RECORDS = 60
TEST_DRUG_RECORDS = 60
TEST_MIN_PLAN_COUNT = 1

_MRF_PUBLICATION_MODELS: tuple[type[Any], ...] = (
    Issuer,
    Plan,
    PlanFormulary,
    PlanBenefitsMarketplace,
    PlanTransparency,
    PlanDrugRaw,
    PlanDrugStats,
    PlanDrugTierStats,
    ImportLog,
    PlanNPIRaw,
    PlanNetworkTierRaw,
    MRFAddress,
    MRFAddressEvidence,
)

PLAN_ID_MAX_LENGTH: int = getattr(Plan.__table__.c.plan_id.type, "length", 14)

MRF_QUEUE_NAME = "arq:MRF"
MRF_FINISH_QUEUE_NAME = "arq:MRF_finish"
MRF_RECOVERABLE_FUNCTIONS = frozenset({"process_json_index", "process_plan", "process_provider", "process_formulary"})
MRF_RUN_STATE_NAMES = (
    "total_work",
    "done_work",
    "expected_work",
    "pending_work",
    "recovery_attempts",
    "finalize_lock",
    "finalized",
)

DEFAULT_MRF_RUN_STATE_TTL_SECONDS = 7 * 24 * 60 * 60
DEFAULT_MRF_RECOVERY_BATCH_SIZE = 100
DEFAULT_MRF_RECOVERY_MAX_ATTEMPTS = 3
DEFAULT_MRF_RECOVERY_FAILURE_WAITS = 5
DEFAULT_MRF_TRANSIENT_MAX_TRIES = 3
DEFAULT_MRF_KEEP_CHUNKS = False
DEFAULT_MRF_ADDRESS_SUMMARY_DEFER_SOURCE_INDEXES = True
DEFAULT_MRF_OPENADDRESSES_BACKFILL = False

_POSTGRES_SETTING_RE = re.compile(r"^\d+(?:\.\d+)?\s*[A-Za-z]*$")
_MRF_ADDRESS_SUMMARY_DEFERRED_INDEX_NAMES = {
    "address_sources",
    "source_issuer_ids",
    "source_issuer_names",
}


def is_test_mode(ctx: dict[str, Any]) -> bool:
    """Return whether the import context requests bounded test behavior."""
    return bool(ctx.get("context", {}).get("test_mode"))


def _is_truthy(value: Any, truthy: tuple[str, ...] = ("yes", "y", "true")) -> bool:
    if value is None:
        return False
    if isinstance(value, str):
        return value.strip().lower() in truthy
    return bool(value)


def _env_int(name: str, default: int, *, minimum: int = 1) -> int:
    os_mod = initial_override("os", os)
    raw_value = os_mod.environ.get(name)
    if raw_value is None or str(raw_value).strip() == "":
        return default
    try:
        parsed_value = int(str(raw_value).strip())
    except TypeError, ValueError:
        initial_logger().warning("Ignoring invalid integer env %s=%r; using %s", name, raw_value, default)
        return default
    return max(parsed_value, minimum)


def _mrf_plan_flush_rows(test_mode: bool = False) -> int:
    test_limit = initial_override("TEST_PLAN_RECORDS", TEST_PLAN_RECORDS)
    default = min(test_limit, 10) if test_mode else 2000
    os_mod = initial_override("os", os)
    if os_mod.environ.get("HLTHPRT_MRF_PLAN_FLUSH_ROWS") is not None:
        return _env_int("HLTHPRT_MRF_PLAN_FLUSH_ROWS", default)
    return _env_int("HLTHPRT_SAVE_PER_PACK", default)


def _mrf_provider_flush_rows(test_mode: bool = False) -> int:
    test_limit = initial_override("TEST_PROVIDER_RECORDS", TEST_PROVIDER_RECORDS)
    default = min(test_limit, 25) if test_mode else 50000
    return _env_int("HLTHPRT_MRF_PROVIDER_FLUSH_ROWS", default)


def _mrf_formulary_flush_rows(test_mode: bool = False) -> int:
    test_limit = initial_override("TEST_DRUG_RECORDS", TEST_DRUG_RECORDS)
    default = min(test_limit, 100) if test_mode else 50000
    return _env_int("HLTHPRT_MRF_FORMULARY_FLUSH_ROWS", default)


def _safe_int(raw: Any, default: int = 0) -> int:
    if raw is None:
        return default
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    try:
        return int(raw)
    except TypeError, ValueError:
        return default


def _postgres_setting_value(env_name: str, default: str) -> str:
    os_mod = initial_override("os", os)
    raw_setting = os_mod.environ.get(env_name, default)
    setting = str(raw_setting if raw_setting is not None else default).strip()
    if not setting or not _POSTGRES_SETTING_RE.fullmatch(setting):
        raise ValueError(f"{env_name} must be a PostgreSQL numeric setting, e.g. '512MB' or '60min'")
    return setting


def _clean_name_part(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value.strip()
    return str(value).strip()


def _coerce_plan_year(candidate: Any) -> int | None:
    if candidate is None:
        return None
    try:
        if isinstance(candidate, int):
            year_value = candidate
        elif isinstance(candidate, float):
            if not candidate.is_integer():
                return None
            year_value = int(candidate)
        else:
            year_text = str(candidate).strip()
            if not year_text:
                return None
            if year_text.endswith(".0"):
                year_text = year_text[:-2]
            year_value = int(year_text)
    except TypeError, ValueError:
        return None
    return year_value if 1900 <= year_value <= 2200 else None


def _extract_plan_years(plan_obj: dict[str, Any]) -> list[int]:
    raw_years = plan_obj.get("years")
    if raw_years is None:
        raw_years = plan_obj.get("year")
    if raw_years is None:
        return []
    candidates = list(raw_years) if isinstance(raw_years, (list, tuple, set)) else [raw_years]
    years: list[int] = []
    for candidate in candidates:
        year_value = _coerce_plan_year(candidate)
        if year_value is not None and year_value not in years:
            years.append(year_value)
    return years


def _normalize_upper(value: Any) -> str | None:
    cleaned = _clean_name_part(value)
    return cleaned.upper() if cleaned else None


def _coerce_text(value: Any) -> str | None:
    cleaned = _clean_name_part(value)
    if cleaned.lower() in {"null", "none", "undefined"}:
        return None
    return cleaned or None


def _parse_timestamp(value: Any) -> datetime.datetime | None:
    if not value:
        return None
    return datetime.datetime.combine(parse_date(value, fuzzy=True), datetime.datetime.min.time())


def _parse_optional_bool(value: Any) -> bool | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in {"true", "yes", "y", "1"}:
            return True
        if lowered in {"false", "no", "n", "0"}:
            return False
    return bool(value)


def _issuer_display_name(
    issuer_id: Any,
    issuer_name: Any = None,
    issuer_marketing_name: Any = None,
    issuer_url: Any = None,
) -> str:
    for candidate in (issuer_name, issuer_marketing_name):
        cleaned = _coerce_text(candidate)
        if cleaned and cleaned.upper() != "N/A":
            return cleaned
    host = urlparse(_coerce_text(issuer_url) or "").hostname
    if host:
        return host.lower()
    return str(issuer_id)


async def _has_valid_mrf_label(
    entry: Any,
    field: str,
    task: dict[str, Any],
    source: str,
    import_log: Any,
) -> bool:
    """Reject missing label identities without inventing a tier or pharmacy type."""
    if isinstance(entry, dict) and isinstance(entry.get(field), str) and entry[field].strip():
        return True
    log_error_fn = initial_override("log_error", log_error)
    await log_error_fn(
        "err",
        f"Mandatory field `{field}` is not present or incorrect.",
        task.get("issuer_array"),
        task.get("url"),
        source,
        "json",
        import_log,
    )
    return False
