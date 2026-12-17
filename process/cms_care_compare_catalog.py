# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""CMS Provider Data catalog discovery, freshness checking, and CSV parsers for Care Compare."""

from __future__ import annotations

import csv
import datetime as dt
import math
import os
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any

CMS_PROVIDER_DATA_CATALOG_URL = os.getenv(
    "HLTHPRT_CMS_CARE_COMPARE_CATALOG_URL",
    "https://data.cms.gov/provider-data/data.json",
)
CMS_PROVIDER_METASTORE_DATASET_URL = (
    "https://data.cms.gov/provider-data/api/1/metastore/schemas/dataset/items/{dataset_id}"
)

FACILITY_TYPES = frozenset({"hospital", "nursing_home", "home_health", "dialysis", "asc"})
MEASURE_DOMAINS = frozenset(
    {
        "complications_deaths",
        "unplanned_visits",
        "timely_effective",
        "outpatient_imaging",
        "asc_quality",
        "patient_experience",
        "home_health_outcomes",
        "dialysis_outcomes",
    }
)
PERFORMANCE_TIERS = frozenset({"better", "same", "worse", "unavailable"})


@dataclass(frozen=True, slots=True)
class CareCompareDatasetSpec:
    """Declarative metadata for one CMS Care Compare Provider Data dataset."""

    dataset_key: str
    default_dataset_id: str
    facility_type: str
    title_exact: tuple[str, ...]
    title_prefixes: tuple[str, ...] = ()
    title_exclude: tuple[str, ...] = ("national", "state", "measure dates")
    env_url_var: str = ""
    env_id_var: str = ""


CARE_COMPARE_DATASET_SPECS: tuple[CareCompareDatasetSpec, ...] = (
    CareCompareDatasetSpec(
        dataset_key="hospital_general",
        default_dataset_id="xubh-q36u",
        facility_type="hospital",
        title_exact=("hospital general information",),
        env_url_var="HLTHPRT_CMS_CC_HOSPITAL_GENERAL_URL",
        env_id_var="HLTHPRT_CMS_CC_HOSPITAL_GENERAL_ID",
    ),
    CareCompareDatasetSpec(
        dataset_key="hospital_hcahps",
        default_dataset_id="dgck-syfz",
        facility_type="hospital",
        title_exact=("patient survey (hcahps) - hospital",),
        env_url_var="HLTHPRT_CMS_CC_HCAHPS_URL",
        env_id_var="HLTHPRT_CMS_CC_HCAHPS_ID",
    ),
    CareCompareDatasetSpec(
        dataset_key="nursing_home",
        default_dataset_id="4pq5-n9py",
        facility_type="nursing_home",
        title_exact=("provider information",),
        env_url_var="HLTHPRT_CMS_CC_NURSING_HOME_URL",
        env_id_var="HLTHPRT_CMS_CC_NURSING_HOME_ID",
    ),
    CareCompareDatasetSpec(
        dataset_key="home_health",
        default_dataset_id="6jpm-sxkc",
        facility_type="home_health",
        title_exact=("home health care agencies",),
        env_url_var="HLTHPRT_CMS_CC_HOME_HEALTH_URL",
        env_id_var="HLTHPRT_CMS_CC_HOME_HEALTH_ID",
    ),
    CareCompareDatasetSpec(
        dataset_key="home_health_hhcahps",
        default_dataset_id="ccn4-8vby",
        facility_type="home_health",
        title_exact=(),
        title_prefixes=("home health care - patient survey (hhcahps)",),
        env_url_var="HLTHPRT_CMS_CC_HHCAHPS_URL",
        env_id_var="HLTHPRT_CMS_CC_HHCAHPS_ID",
    ),
    CareCompareDatasetSpec(
        dataset_key="dialysis",
        default_dataset_id="23ew-n7w9",
        facility_type="dialysis",
        title_exact=("dialysis facility - listing by facility",),
        env_url_var="HLTHPRT_CMS_CC_DIALYSIS_URL",
        env_id_var="HLTHPRT_CMS_CC_DIALYSIS_ID",
    ),
    CareCompareDatasetSpec(
        dataset_key="hospital_complications_deaths",
        default_dataset_id="ynj2-r877",
        facility_type="hospital",
        title_exact=("complications and deaths - hospital",),
        env_url_var="HLTHPRT_CMS_CC_COMPLICATIONS_URL",
        env_id_var="HLTHPRT_CMS_CC_COMPLICATIONS_ID",
    ),
    CareCompareDatasetSpec(
        dataset_key="hospital_unplanned_visits",
        default_dataset_id="632h-zaca",
        facility_type="hospital",
        title_exact=("unplanned hospital visits - hospital",),
        env_url_var="HLTHPRT_CMS_CC_UNPLANNED_VISITS_URL",
        env_id_var="HLTHPRT_CMS_CC_UNPLANNED_VISITS_ID",
    ),
    CareCompareDatasetSpec(
        dataset_key="hospital_timely_effective",
        default_dataset_id="yv7e-xc69",
        facility_type="hospital",
        title_exact=("timely and effective care - hospital",),
        env_url_var="HLTHPRT_CMS_CC_TIMELY_EFFECTIVE_URL",
        env_id_var="HLTHPRT_CMS_CC_TIMELY_EFFECTIVE_ID",
    ),
    CareCompareDatasetSpec(
        dataset_key="hospital_outpatient_imaging",
        default_dataset_id="wkfw-kthe",
        facility_type="hospital",
        title_exact=("outpatient imaging efficiency - hospital",),
        env_url_var="HLTHPRT_CMS_CC_OUTPATIENT_IMAGING_URL",
        env_id_var="HLTHPRT_CMS_CC_OUTPATIENT_IMAGING_ID",
    ),
    CareCompareDatasetSpec(
        dataset_key="asc_quality",
        default_dataset_id="4jcv-atw7",
        facility_type="asc",
        title_exact=("ambulatory surgical center quality measures - facility",),
        env_url_var="HLTHPRT_CMS_CC_ASC_QUALITY_URL",
        env_id_var="HLTHPRT_CMS_CC_ASC_QUALITY_ID",
    ),
)
SPEC_BY_KEY: Mapping[str, CareCompareDatasetSpec] = {spec.dataset_key: spec for spec in CARE_COMPARE_DATASET_SPECS}


@dataclass(frozen=True, slots=True)
class ResolvedDatasetSource:
    """Resolved live CMS Provider Data distribution metadata for one dataset."""

    dataset_key: str
    dataset_id: str
    dataset_title: str
    catalog_modified: str | None
    download_url: str
    http_etag: str | None = None
    http_last_modified: str | None = None


_UNAVAILABLE_TOKENS = frozenset(
    {
        "",
        "-",
        "--",
        "n/a",
        "na",
        "not available",
        "not applicable",
        "none",
        "null",
        "number of cases too small",
    }
)
_HCAHPS_STAR_MEASURE_FIELDS: Mapping[str, str] = {
    "H_STAR_RATING": "summary",
    "H_COMP_1_STAR_RATING": "nurse_communication",
    "H_COMP_2_STAR_RATING": "doctor_communication",
    "H_COMP_3_STAR_RATING": "staff_responsiveness",
    "H_COMP_5_STAR_RATING": "medicine_communication",
    "H_COMP_6_STAR_RATING": "discharge_information",
    "H_COMP_7_STAR_RATING": "care_transition",
    "H_CLEAN_STAR_RATING": "cleanliness",
    "H_QUIET_STAR_RATING": "quietness",
    "H_HSP_RATING_STAR_RATING": "overall_hospital_rating",
    "H_RECMND_STAR_RATING": "recommend_hospital",
}
_ASC_RATE_MEASURES: tuple[tuple[str, str, str], ...] = (
    ("ASC-1", "Patient Burn", "patient_safety"),
    ("ASC-2", "Patient Fall", "patient_safety"),
    ("ASC-3", "Wrong Site, Wrong Side, Wrong Patient, Wrong Procedure, Wrong Implant", "patient_safety"),
    ("ASC-4", "All-Cause Hospital Transfer/Admission", "patient_safety"),
    ("ASC-9", "Endoscopy/Polyp Surveillance: Appropriate Follow-Up Interval for Normal Colonoscopy", "colonoscopy"),
    ("ASC-11", "Cataracts: Improvement in Patient's Visual Function within 90 Days", "cataract"),
    ("ASC-13", "Normothermia Outcome", "patient_safety"),
    ("ASC-14", "Unplanned Anterior Vitrectomy", "cataract"),
)
_ASC_RSHV_MEASURES: tuple[tuple[str, str, str, str], ...] = (
    (
        "ASC-12",
        "Facility 7-Day Risk-Standardized Hospital Visit Rate after Outpatient Colonoscopy",
        "colonoscopy",
        "ASC-12 RSHV Rate",
    ),
    (
        "ASC-17",
        "Hospital Visits after Orthopedic Ambulatory Surgical Center Procedures",
        "orthopedic",
        "ASC-17 RSHV Rate",
    ),
    (
        "ASC-18",
        "Hospital Visits after Urology Ambulatory Surgical Center Procedures",
        "urology",
        "ASC-18 RSHV Rate",
    ),
    (
        "ASC-19",
        "Facility-Level 7-Day Hospital Visits after General Surgery Procedures Performed at ASCs",
        "patient_safety",
        "ASC-19 RSHV Ratio",
    ),
)
_DIALYSIS_OUTCOME_SPECS: tuple[tuple[str, str, str, str, str, str, str, str], ...] = (
    (
        "SMR",
        "Standardized Mortality Ratio / Patient Survival",
        "Patient Survival Category Text",
        "Mortality Rate (Facility)",
        "Number of Patients included in survival summary",
        "Mortality Rate: Lower Confidence Limit (2.5%)",
        "Mortality Rate: Upper Confidence Limit (97.5%)",
        "SMR Date",
    ),
    (
        "SHR",
        "Standardized Hospitalization Ratio",
        "Patient hospitalization category text",
        "Hospitalization Rate (Facility)",
        "Number of patients included in hospitalization summary",
        "Hospitalization Rate: Lower Confidence Limit (2.5%)",
        "Hospitalization Rate: Upper Confidence Limit (97.5%)",
        "SHR Date",
    ),
    (
        "SRR",
        "Standardized Hospital Readmission Ratio",
        "Patient Hospital Readmission Category",
        "Readmission Rate (Facility)",
        "Number of hospitalizations included in hospital readmission summary",
        "Readmission Rate: Lower Confidence Limit (2.5%)",
        "Readmission Rate: Upper Confidence Limit (97.5%)",
        "SRR Date",
    ),
    (
        "STRR",
        "Standardized Transfusion Ratio",
        "Patient Transfusion category text",
        "Transfusion Rate (Facility)",
        "Number of patients included in the transfusion summary",
        "Transfusion Rate: Lower Confidence Limit (2.5%)",
        "Transfusion Rate: Upper Confidence Limit (97.5%)",
        "STrR Date",
    ),
    (
        "SIR",
        "Standardized Infection Ratio (Bloodstream Infections)",
        "Patient Infection category text",
        "Standard Infection Ratio",
        "",
        "SIR: Lower Confidence Limit (2.5%)",
        "SIR: Upper Confidence Limit (97.5%)",
        "SIR Date",
    ),
    (
        "FISTULA",
        "Fistula Rate",
        "Fistula Category Text",
        "Fistula Rate (Facility)",
        "Number of Patients included in fistula summary",
        "Fistula Rate: Lower Confidence Limit (2.5%)",
        "Fistula Rate: Upper Confidence Limit (97.5%)",
        "",
    ),
    (
        "FYSWR",
        "First Year Standardized Kidney Transplant Waitlist Ratio",
        "FYSWR category text",
        "First Year Standardized Kidney Transplant Waitlist Ratio",
        "Number of patients in this facility for FYSWR",
        "95% C.I. (lower limit) for FYSWR",
        "95% C.I. (upper limit) for FYSWR",
        "FYSWR Date",
    ),
    (
        "SEDR",
        "Standardized Emergency Department Encounter Ratio",
        "SEDR category text",
        "Standardized ED visits ratio (Facility)",
        "Number of patients included in SEDR summary",
        "SEDR: Lower Confidence Limit (2.5%)",
        "SEDR: Upper Confidence Limit (97.5%)",
        "SEDR Date",
    ),
    (
        "ED30",
        "Standardized ED Visits within 30 Days of Hospital Discharge",
        "ED30 Category text",
        "Standardized ED visits within 30 days of hospital discharge ratio (Facility)",
        "Number of hospitalizations included in ED30 summary",
        "ED30: Lower Confidence Limit (2.5%)",
        "ED30: Upper Confidence Limit (97.5%)",
        "ED30 Date",
    ),
)
_HOME_HEALTH_OUTCOME_SPECS: tuple[tuple[str, str, str, str, str, str, str, str], ...] = (
    (
        "HH_DTC",
        "Discharge to Community Risk-Standardized Rate",
        "DTC Performance Categorization",
        "DTC Risk-Standardized Rate",
        "DTC Denominator",
        "DTC Risk-Standardized Rate (Lower Limit)",
        "DTC Risk-Standardized Rate (Upper Limit)",
        "Footnote for DTC Risk-Standardized Rate",
    ),
    (
        "HH_PPR",
        "Potentially Preventable 30-Day Post-Discharge Readmission Rate",
        "PPR Performance Categorization",
        "PPR Risk-Standardized Rate",
        "PPR Denominator",
        "PPR Risk-Standardized Rate (Lower Limit)",
        "PPR Risk-Standardized Rate (Upper Limit)",
        "Footnote for PPR Risk-Standardized Rate",
    ),
    (
        "HH_PPH",
        "Potentially Preventable Hospitalizations Rate",
        "PPH Performance Categorization",
        "PPH Risk-Standardized Rate",
        "PPH Denominator",
        "PPH Risk-Standardized Rate (Lower Limit)",
        "PPH Risk-Standardized Rate (Upper Limit)",
        "Footnote for PPH Risk-Standardized Rate",
    ),
)
_DIALYSIS_DATE_RANGE_RE = re.compile(r"(\d{2}[A-Za-z]{3}\d{4})\s*-\s*(\d{2}[A-Za-z]{3}\d{4})")


def normalize_text(raw: Any, max_len: int | None = None) -> str | None:
    """Trim whitespace and drop CMS placeholder tokens."""
    if raw is None:
        return None
    cleaned = " ".join(str(raw).strip().split())
    if not cleaned or cleaned.lower() in _UNAVAILABLE_TOKENS:
        return None
    if max_len is not None and len(cleaned) > max_len:
        return cleaned[:max_len]
    return cleaned


def normalize_raw_text(raw: Any, max_len: int | None = None) -> str | None:
    """Trim whitespace while preserving display strings like 'Not Available'."""
    if raw is None:
        return None
    cleaned = " ".join(str(raw).strip().split())
    if not cleaned or cleaned == "-":
        return None
    if max_len is not None and len(cleaned) > max_len:
        return cleaned[:max_len]
    return cleaned


def normalize_ccn(raw: Any) -> str | None:
    """Normalize a CMS Certification Number (CCN) preserving leading zeros."""
    cleaned = "".join(ch for ch in str(raw or "").strip().upper() if ch.isalnum())
    if not cleaned:
        return None
    if cleaned.isdigit() and len(cleaned) < 6:
        cleaned = cleaned.zfill(6)
    return cleaned[:32]


def normalize_npi(raw: Any) -> int | None:
    """Normalize a 10-digit NPI string into a positive integer."""
    digits = "".join(ch for ch in str(raw or "").strip() if ch.isdigit())
    if len(digits) != 10:
        return None
    value = int(digits)
    return value if value > 0 else None


def normalize_state(raw: Any) -> str | None:
    """Normalize a 2-letter US state or territory code."""
    cleaned = "".join(ch for ch in str(raw or "").strip().upper() if ch.isalpha())
    return cleaned[:2] if len(cleaned) >= 2 else None


def normalize_zip5(raw: Any) -> str | None:
    """Normalize a US ZIP code to 5 digits."""
    digits = "".join(ch for ch in str(raw or "").strip() if ch.isdigit())
    if not digits:
        return None
    if len(digits) >= 5:
        return digits[:5]
    if len(digits) in {3, 4}:
        return digits.zfill(5)
    return None


def normalize_phone(raw: Any) -> str | None:
    """Normalize a US phone number to 10 digits."""
    digits = "".join(ch for ch in str(raw or "").strip() if ch.isdigit())
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    return digits if len(digits) == 10 else None


def parse_bool(raw: Any) -> bool | None:
    """Parse CMS Yes/No/Y/N indicators."""
    cleaned = str(raw or "").strip().lower()
    if cleaned in {"y", "yes", "true", "1"}:
        return True
    if cleaned in {"n", "no", "false", "0"}:
        return False
    return None


def parse_int(raw: Any) -> int | None:
    """Parse integer values with comma stripping and N/A handling."""
    cleaned = normalize_text(raw)
    if cleaned is None:
        return None
    stripped = cleaned.replace(",", "").replace("%", "").strip()
    if not stripped:
        return None
    try:
        parsed = float(stripped)
    except ValueError:
        return None
    if not math.isfinite(parsed):
        return None
    return int(parsed)


def parse_float(raw: Any) -> float | None:
    """Parse floating-point values with comma/percent stripping and N/A handling."""
    cleaned = normalize_text(raw)
    if cleaned is None:
        return None
    stripped = cleaned.replace(",", "").replace("%", "").replace("$", "").strip()
    if not stripped:
        return None
    try:
        parsed = float(stripped)
    except ValueError:
        return None
    return parsed if math.isfinite(parsed) else None


def parse_star_rating(raw: Any) -> Decimal | None:
    """Parse a CMS 1.0-5.0 star rating (supporting Home Health half-stars)."""
    cleaned = normalize_text(raw)
    if cleaned is None:
        return None
    stripped = cleaned.replace(",", "").strip()
    try:
        raw_dec = Decimal(stripped)
        if not raw_dec.is_finite():
            return None
        value = raw_dec.quantize(Decimal("0.1"))
    except InvalidOperation:
        return None
    if value < Decimal("1.0") or value > Decimal("5.0"):
        return None
    return value


def parse_date(raw: Any) -> dt.date | None:
    """Parse MM/DD/YYYY, YYYY-MM-DD, or DDMonYYYY CMS date strings."""
    cleaned = normalize_text(raw)
    if cleaned is None:
        return None
    for fmt in ("%m/%d/%Y", "%Y-%m-%d", "%d%b%Y", "%Y/%m/%d"):
        try:
            return dt.datetime.strptime(cleaned, fmt).date()
        except ValueError:
            continue
    return None


def parse_dialysis_date_range(raw: Any) -> tuple[dt.date | None, dt.date | None]:
    """Parse Dialysis range strings like '01Jan2022-31Dec2025'."""
    cleaned = normalize_text(raw)
    if not cleaned:
        return (None, None)
    match = _DIALYSIS_DATE_RANGE_RE.search(cleaned)
    if not match:
        return (None, None)
    return (parse_date(match.group(1)), parse_date(match.group(2)))


def normalize_performance_tier(compared_to_national: Any) -> str:
    """Normalize CMS comparison labels to better / same / worse / unavailable."""
    cleaned = str(compared_to_national or "").strip().lower()
    if not cleaned or cleaned in _UNAVAILABLE_TOKENS:
        return "unavailable"
    if "too small" in cleaned or "not available" in cleaned or "not enough" in cleaned or "not reported" in cleaned:
        return "unavailable"
    if "better than" in cleaned or "fewer" in cleaned and "national" in cleaned:
        return "better"
    if "worse than" in cleaned or "more" in cleaned and "national" in cleaned:
        return "worse"
    if "no different" in cleaned or "same as" in cleaned or "as expected" in cleaned:
        return "same"
    return "unavailable"


def classify_condition_group(
    measure_id: str,
    measure_name: str,
    source_condition: str | None = None,
    measure_domain: str | None = None,
) -> str:
    """Map CMS measure identifiers and labels to clean API filterable clinical groups."""
    mid = (measure_id or "").strip().upper()
    text_blob = f"{mid} {(measure_name or '').lower()} {(source_condition or '').lower()}"

    if measure_domain == "patient_experience":
        return "patient_experience"
    if measure_domain == "dialysis_outcomes":
        return "renal"
    if measure_domain == "outpatient_imaging" or mid.startswith(
        ("OP-8", "OP_8", "OP-10", "OP_10", "OP-13", "OP_13", "OP-39", "OP_39")
    ):
        return "imaging"
    if "HIP_KNEE" in mid or "hip/knee" in text_blob or "hip or knee" in text_blob:
        return "hip_knee"
    if "CABG" in mid or "coronary artery bypass" in text_blob:
        return "cabg"
    if "_AMI" in mid or "heart attack" in text_blob or "myocardial infarction" in text_blob:
        return "ami"
    if "_HF" in mid or "heart failure" in text_blob:
        return "heart_failure"
    if "_COPD" in mid or "copd" in text_blob or "chronic obstructive pulmonary" in text_blob:
        return "copd"
    if "_PN" in mid or "pneumonia" in text_blob:
        return "pneumonia"
    if mid.startswith(("SEP_", "SEP-")) or "sepsis" in text_blob:
        return "sepsis"
    if "_STK" in mid or "stroke" in text_blob:
        return "stroke"
    if mid in {"OP_29", "OP-29", "OP_32", "OP-32", "ASC-9", "ASC-12"} or "colonoscopy" in text_blob:
        return "colonoscopy"
    if mid in {"OP_31", "OP-31", "ASC-11", "ASC-14"} or "cataract" in text_blob or "vitrectomy" in text_blob:
        return "cataract"
    if mid in {"ASC-17"} or "orthopedic" in text_blob:
        return "orthopedic"
    if mid in {"ASC-18"} or "urology" in text_blob:
        return "urology"
    if mid.startswith(("PSI_", "PSI-", "ASC-1", "ASC-2", "ASC-3", "ASC-4", "ASC-13", "ASC-19")):
        return "patient_safety"
    if mid.startswith(("OP_18", "OP-18", "OP_22", "OP-22", "OP_23", "OP-23")) or "emergency department" in text_blob:
        return "emergency"
    if (
        mid.startswith(("PC_", "PC-", "SMM"))
        or "maternal" in text_blob
        or "pregnancy" in text_blob
        or "delivery" in text_blob
    ):
        return "maternal"
    if "HOSP_WIDE" in mid or mid.startswith(("READM_", "EDAC_", "HH_PPR", "HH_PPH", "HH_DTC", "OP_35", "OP_36")):
        return "readmission_general"
    if "infection" in text_blob or "vaccination" in text_blob or "immunization" in text_blob:
        return "infection"
    return "other"


def _effective_dataset_id(spec: CareCompareDatasetSpec) -> tuple[str, bool]:
    override = os.getenv(spec.env_id_var, "").strip().lower() if spec.env_id_var else ""
    if override:
        return override, True
    return spec.default_dataset_id.lower(), False


def _select_csv_download_url(dataset: Mapping[str, Any]) -> str | None:
    for dist in dataset.get("distribution") or ():
        if not isinstance(dist, Mapping):
            continue
        url = str(dist.get("downloadURL") or "").strip()
        if url.lower().endswith(".csv"):
            return url
    return None


def _match_catalog_dataset(
    spec: CareCompareDatasetSpec,
    target_id: str,
    datasets: Sequence[Mapping[str, Any]],
    by_id: Mapping[str, Mapping[str, Any]],
    *,
    allow_title_fallback: bool = True,
) -> Mapping[str, Any] | None:
    selected = by_id.get(target_id)
    if selected is not None:
        return selected
    for ds in datasets:
        landing = ds.get("landingPage")
        landing_text = (
            str(landing.get("accessURL") or landing.get("@id") or landing)
            if isinstance(landing, Mapping)
            else str(landing or "")
        ).lower()
        if f"/dataset/{target_id}" in landing_text:
            return ds
    if not allow_title_fallback:
        return None
    for ds in datasets:
        title_norm = " ".join(str(ds.get("title") or "").strip().lower().split())
        if not title_norm or any(excl in title_norm for excl in spec.title_exclude):
            continue
        if title_norm in spec.title_exact or any(title_norm.startswith(prefix) for prefix in spec.title_prefixes):
            return ds
    return None


def resolve_datasets_from_catalog(
    catalog: Mapping[str, Any],
    specs: Iterable[CareCompareDatasetSpec] = CARE_COMPARE_DATASET_SPECS,
) -> dict[str, ResolvedDatasetSource]:
    """Resolve all Care Compare datasets by ID first, with exact/prefix title fallback."""
    datasets = [ds for ds in (catalog.get("dataset") or ()) if isinstance(ds, Mapping)]
    by_id = {
        str(ds.get("identifier") or "").strip().lower(): ds
        for ds in datasets
        if str(ds.get("identifier") or "").strip()
    }
    resolved_by_key: dict[str, ResolvedDatasetSource] = {}
    for spec in specs:
        override_url = os.getenv(spec.env_url_var, "").strip() if spec.env_url_var else ""
        target_id, is_explicit_override = _effective_dataset_id(spec)
        if override_url:
            resolved_by_key[spec.dataset_key] = ResolvedDatasetSource(
                dataset_key=spec.dataset_key,
                dataset_id=target_id,
                dataset_title=spec.title_exact[0] if spec.title_exact else spec.dataset_key,
                catalog_modified=None,
                download_url=override_url,
            )
            continue
        selected = _match_catalog_dataset(
            spec, target_id, datasets, by_id, allow_title_fallback=not is_explicit_override
        )
        if selected is None:
            raise ValueError(
                f"Could not find CMS Care Compare dataset {spec.dataset_key!r} (id={target_id!r}) in catalog."
            )
        csv_url = _select_csv_download_url(selected)
        if not csv_url:
            raise ValueError(
                f"Could not find CSV downloadURL for CMS Care Compare dataset {spec.dataset_key!r} (id={target_id!r})."
            )
        resolved_by_key[spec.dataset_key] = ResolvedDatasetSource(
            dataset_key=spec.dataset_key,
            dataset_id=str(selected.get("identifier") or target_id).strip().lower(),
            dataset_title=str(selected.get("title") or spec.dataset_key).strip()[:255],
            catalog_modified=normalize_raw_text(selected.get("modified"), 64),
            download_url=csv_url,
        )
    return resolved_by_key


def detect_changed_datasets(
    resolved_by_key: Mapping[str, ResolvedDatasetSource],
    stored_by_key: Mapping[str, Mapping[str, Any]],
) -> list[str]:
    """Return sorted dataset_keys whose live CMS metadata differs or lacks freshness validators."""
    changed_keys: list[str] = []
    for key, live in sorted(resolved_by_key.items()):
        stored = stored_by_key.get(key)
        if not stored:
            changed_keys.append(key)
            continue
        has_validator = bool(live.catalog_modified or live.http_etag or live.http_last_modified)
        if (
            not has_validator
            or str(stored.get("dataset_id") or "").lower() != live.dataset_id.lower()
            or str(stored.get("download_url") or "") != live.download_url
            or (stored.get("catalog_modified") or None) != (live.catalog_modified or None)
            or (live.http_etag and (stored.get("http_etag") or None) != live.http_etag)
            or (
                not live.http_etag
                and live.http_last_modified
                and (stored.get("http_last_modified") or None) != live.http_last_modified
            )
        ):
            changed_keys.append(key)
    return changed_keys


def _base_facility_record(
    *,
    facility_type: str,
    medicare_ccn: str,
    facility_name: str,
    dataset_id: str,
    source_modified: str | None,
    import_id: str,
    now: dt.datetime,
    **overrides: Any,
) -> dict[str, Any]:
    record_by_field: dict[str, Any] = {
        "facility_type": facility_type,
        "medicare_ccn": medicare_ccn,
        "source_npi": None,
        "facility_name": facility_name,
        "address_line1": None,
        "address_line2": None,
        "city": None,
        "state": None,
        "zip_code": None,
        "county_name": None,
        "telephone_number": None,
        "latitude": None,
        "longitude": None,
        "facility_subtype": None,
        "ownership_type": None,
        "emergency_services": None,
        "birthing_friendly": None,
        "chain_name": None,
        "certified_beds": None,
        "overall_star_rating": None,
        "overall_rating_footnote": None,
        "patient_experience_star_rating": None,
        "health_inspection_star_rating": None,
        "staffing_star_rating": None,
        "quality_measure_star_rating": None,
        "long_stay_qm_star_rating": None,
        "short_stay_qm_star_rating": None,
        "measures_total": 0,
        "measures_better": 0,
        "measures_same": 0,
        "measures_worse": 0,
        "survey_completed_count": None,
        "survey_response_rate_pct": None,
        "survey_start_date": None,
        "survey_end_date": None,
        "rating_details": {},
        "source_dataset_id": dataset_id,
        "source_modified": source_modified,
        "import_id": import_id,
        "updated_at": now,
    }
    record_by_field.update(overrides)
    return record_by_field


def _base_measure_record(
    *,
    facility_type: str,
    medicare_ccn: str,
    measure_domain: str,
    measure_id: str,
    measure_name: str,
    dataset_id: str,
    now: dt.datetime,
    **overrides: Any,
) -> dict[str, Any]:
    measure_by_field: dict[str, Any] = {
        "facility_type": facility_type,
        "medicare_ccn": medicare_ccn,
        "measure_domain": measure_domain,
        "measure_id": measure_id,
        "measure_name": measure_name,
        "condition_group": None,
        "source_condition": None,
        "compared_to_national": None,
        "performance_tier": "unavailable",
        "score_numeric": None,
        "score_text": None,
        "star_rating": None,
        "denominator": None,
        "lower_estimate": None,
        "higher_estimate": None,
        "patient_count": None,
        "patients_returned": None,
        "footnote": None,
        "start_date": None,
        "end_date": None,
        "reporting_year": None,
        "source_dataset_id": dataset_id,
        "updated_at": now,
    }
    measure_by_field.update(overrides)
    return measure_by_field


def _hospital_group_counts(csv_entry: Mapping[str, Any], prefix: str, *, has_tier_counts: bool) -> dict[str, Any]:
    counts_by_field: dict[str, Any] = {
        "group_count": parse_int(csv_entry.get(f"{prefix} Group Measure Count")),
        "facility_count": parse_int(csv_entry.get(f"Count of Facility {prefix} Measures")),
        "footnote": normalize_text(csv_entry.get(f"{prefix} Group Footnote"), 64),
    }
    if has_tier_counts:
        counts_by_field["better"] = parse_int(csv_entry.get(f"Count of {prefix} Measures Better"))
        counts_by_field["no_different"] = parse_int(csv_entry.get(f"Count of {prefix} Measures No Different"))
        counts_by_field["worse"] = parse_int(csv_entry.get(f"Count of {prefix} Measures Worse"))
    return counts_by_field


def parse_hospital_general_row(
    csv_entry: Mapping[str, Any],
    *,
    dataset_id: str,
    source_modified: str | None,
    import_id: str,
    now: dt.datetime,
) -> dict[str, Any] | None:
    """Parse one Hospital General Information (xubh-q36u) row."""
    ccn = normalize_ccn(csv_entry.get("Facility ID") or csv_entry.get("Provider ID"))
    name = normalize_raw_text(csv_entry.get("Facility Name") or csv_entry.get("Hospital Name"), 256)
    if not ccn or not name:
        return None
    measure_groups_by_name = {
        "mortality": _hospital_group_counts(csv_entry, "MORT", has_tier_counts=True),
        "safety": _hospital_group_counts(csv_entry, "Safety", has_tier_counts=True),
        "readmission": _hospital_group_counts(csv_entry, "READM", has_tier_counts=True),
        "patient_experience": _hospital_group_counts(csv_entry, "Pt Exp", has_tier_counts=False),
        "timely_effective": _hospital_group_counts(csv_entry, "TE", has_tier_counts=False),
    }
    return _base_facility_record(
        facility_type="hospital",
        medicare_ccn=ccn,
        facility_name=name,
        dataset_id=dataset_id,
        source_modified=source_modified,
        import_id=import_id,
        now=now,
        address_line1=normalize_raw_text(csv_entry.get("Address"), 256),
        city=normalize_raw_text(csv_entry.get("City/Town") or csv_entry.get("City"), 128),
        state=normalize_state(csv_entry.get("State")),
        zip_code=normalize_zip5(csv_entry.get("ZIP Code")),
        county_name=normalize_raw_text(csv_entry.get("County/Parish") or csv_entry.get("County Name"), 128),
        telephone_number=normalize_phone(csv_entry.get("Telephone Number")),
        facility_subtype=normalize_raw_text(csv_entry.get("Hospital Type"), 128),
        ownership_type=normalize_raw_text(csv_entry.get("Hospital Ownership"), 128),
        emergency_services=parse_bool(csv_entry.get("Emergency Services")),
        birthing_friendly=parse_bool(csv_entry.get("Meets criteria for birthing friendly designation")),
        overall_star_rating=parse_star_rating(csv_entry.get("Hospital overall rating")),
        overall_rating_footnote=normalize_text(csv_entry.get("Hospital overall rating footnote"), 64),
        rating_details={"measure_groups": measure_groups_by_name},
    )


def _ensure_hcahps_hospital_record(
    csv_entry: Mapping[str, Any],
    facilities_by_key: dict[tuple[str, str], dict[str, Any]],
    *,
    ccn: str,
    dataset_id: str,
    source_modified: str | None,
    import_id: str,
    now: dt.datetime,
) -> dict[str, Any] | None:
    facility_key = ("hospital", ccn)
    existing = facilities_by_key.get(facility_key)
    if existing is not None:
        return existing
    name = normalize_raw_text(csv_entry.get("Facility Name"), 256)
    if not name:
        return None
    created = _base_facility_record(
        facility_type="hospital",
        medicare_ccn=ccn,
        facility_name=name,
        dataset_id=dataset_id,
        source_modified=source_modified,
        import_id=import_id,
        now=now,
        address_line1=normalize_raw_text(csv_entry.get("Address"), 256),
        city=normalize_raw_text(csv_entry.get("City/Town") or csv_entry.get("City"), 128),
        state=normalize_state(csv_entry.get("State")),
        zip_code=normalize_zip5(csv_entry.get("ZIP Code")),
        county_name=normalize_raw_text(csv_entry.get("County/Parish"), 128),
        telephone_number=normalize_phone(csv_entry.get("Telephone Number")),
    )
    facilities_by_key[facility_key] = created
    return created


def _apply_hcahps_facility_stars(
    facility_by_field: dict[str, Any],
    measure_id: str,
    star_field: str,
    star_val: Decimal | None,
    completed: int | None,
    response_rate: float | None,
    start_date: dt.date | None,
    end_date: dt.date | None,
) -> None:
    if star_val is not None:
        facility_by_field["rating_details"].setdefault("hcahps_stars", {})[star_field] = float(star_val)
    if measure_id != "H_STAR_RATING":
        return
    if star_val is not None:
        facility_by_field["patient_experience_star_rating"] = star_val
    if completed is not None:
        facility_by_field["survey_completed_count"] = completed
    if response_rate is not None:
        facility_by_field["survey_response_rate_pct"] = Decimal(str(round(response_rate, 2)))
    if start_date is not None:
        facility_by_field["survey_start_date"] = start_date
    if end_date is not None:
        facility_by_field["survey_end_date"] = end_date


def apply_hospital_hcahps_row(
    csv_entry: Mapping[str, Any],
    facilities_by_key: dict[tuple[str, str], dict[str, Any]],
    *,
    dataset_id: str,
    source_modified: str | None,
    import_id: str,
    now: dt.datetime,
) -> dict[str, Any] | None:
    """Merge HCAHPS (dgck-syfz) star rating into facility and emit a patient-experience measure row."""
    ccn = normalize_ccn(csv_entry.get("Facility ID"))
    measure_id = normalize_raw_text(csv_entry.get("HCAHPS Measure ID"), 64)
    star_field = _HCAHPS_STAR_MEASURE_FIELDS.get(measure_id or "")
    if not ccn or not measure_id or star_field is None:
        return None
    facility_by_field = _ensure_hcahps_hospital_record(
        csv_entry,
        facilities_by_key,
        ccn=ccn,
        dataset_id=dataset_id,
        source_modified=source_modified,
        import_id=import_id,
        now=now,
    )
    if facility_by_field is None:
        return None
    star_val = parse_star_rating(csv_entry.get("Patient Survey Star Rating"))
    completed = parse_int(csv_entry.get("Number of Completed Surveys"))
    response_rate = parse_float(csv_entry.get("Survey Response Rate Percent"))
    start_date, end_date = parse_date(csv_entry.get("Start Date")), parse_date(csv_entry.get("End Date"))
    _apply_hcahps_facility_stars(
        facility_by_field, measure_id, star_field, star_val, completed, response_rate, start_date, end_date
    )
    question = (
        normalize_raw_text(csv_entry.get("HCAHPS Question") or csv_entry.get("HCAHPS Answer Description"), 512)
        or measure_id
    )
    return _base_measure_record(
        facility_type="hospital",
        medicare_ccn=ccn,
        measure_domain="patient_experience",
        measure_id=measure_id,
        measure_name=question,
        dataset_id=dataset_id,
        now=now,
        condition_group="patient_experience",
        source_condition="Patient Survey (HCAHPS)",
        score_numeric=float(star_val) if star_val is not None else None,
        score_text=normalize_raw_text(csv_entry.get("Patient Survey Star Rating"), 128),
        star_rating=star_val,
        denominator=completed,
        patient_count=completed,
        footnote=normalize_text(csv_entry.get("Patient Survey Star Rating Footnote"), 128),
        start_date=start_date,
        end_date=end_date,
        reporting_year=end_date.year if end_date else None,
    )


def _nursing_home_rating_details(csv_entry: Mapping[str, Any]) -> dict[str, Any]:
    raw_details_by_field = {
        "legal_business_name": normalize_raw_text(csv_entry.get("Legal Business Name"), 256),
        "avg_residents_per_day": parse_float(csv_entry.get("Average Number of Residents per Day")),
        "provider_resides_in_hospital": parse_bool(csv_entry.get("Provider Resides in Hospital")),
        "special_focus_status": normalize_text(csv_entry.get("Special Focus Status"), 64),
        "abuse_icon": parse_bool(csv_entry.get("Abuse Icon")),
        "high_performing_icon": parse_bool(csv_entry.get("High Performing Icon")),
        "changed_ownership_last_12m": parse_bool(csv_entry.get("Provider Changed Ownership in Last 12 Months")),
        "total_nurse_hours_per_resident_day": parse_float(
            csv_entry.get("Reported Total Nurse Staffing Hours per Resident per Day")
        ),
        "rn_hours_per_resident_day": parse_float(csv_entry.get("Reported RN Staffing Hours per Resident per Day")),
        "total_nurse_turnover_pct": parse_float(csv_entry.get("Total nursing staff turnover")),
        "rn_turnover_pct": parse_float(csv_entry.get("Registered Nurse turnover")),
        "number_of_fines": parse_int(csv_entry.get("Number of Fines")),
        "total_fines_usd": parse_float(csv_entry.get("Total Amount of Fines in Dollars")),
        "payment_denials": parse_int(csv_entry.get("Number of Payment Denials")),
        "total_penalties": parse_int(csv_entry.get("Total Number of Penalties")),
        "processing_date": normalize_text(csv_entry.get("Processing Date"), 32),
    }
    return {field: val for field, val in raw_details_by_field.items() if val is not None}


def parse_nursing_home_row(
    csv_entry: Mapping[str, Any],
    *,
    dataset_id: str,
    source_modified: str | None,
    import_id: str,
    now: dt.datetime,
) -> dict[str, Any] | None:
    """Parse one Nursing Home / SNF Provider Information (4pq5-n9py) row."""
    ccn = normalize_ccn(csv_entry.get("CMS Certification Number (CCN)") or csv_entry.get("Federal Provider Number"))
    name = normalize_raw_text(csv_entry.get("Provider Name"), 256)
    if not ccn or not name:
        return None
    return _base_facility_record(
        facility_type="nursing_home",
        medicare_ccn=ccn,
        facility_name=name,
        dataset_id=dataset_id,
        source_modified=source_modified,
        import_id=import_id,
        now=now,
        address_line1=normalize_raw_text(csv_entry.get("Provider Address"), 256),
        city=normalize_raw_text(csv_entry.get("City/Town") or csv_entry.get("Provider City"), 128),
        state=normalize_state(csv_entry.get("State") or csv_entry.get("Provider State")),
        zip_code=normalize_zip5(csv_entry.get("ZIP Code") or csv_entry.get("Provider Zip Code")),
        county_name=normalize_raw_text(csv_entry.get("County/Parish") or csv_entry.get("Provider County Name"), 128),
        telephone_number=normalize_phone(csv_entry.get("Telephone Number") or csv_entry.get("Provider Phone Number")),
        latitude=parse_float(csv_entry.get("Latitude")),
        longitude=parse_float(csv_entry.get("Longitude")),
        facility_subtype=normalize_raw_text(csv_entry.get("Provider Type"), 128),
        ownership_type=normalize_raw_text(csv_entry.get("Ownership Type"), 128),
        chain_name=normalize_raw_text(csv_entry.get("Chain Name"), 256),
        certified_beds=parse_int(csv_entry.get("Number of Certified Beds")),
        overall_star_rating=parse_star_rating(csv_entry.get("Overall Rating")),
        overall_rating_footnote=normalize_text(csv_entry.get("Overall Rating Footnote"), 64),
        health_inspection_star_rating=parse_star_rating(csv_entry.get("Health Inspection Rating")),
        staffing_star_rating=parse_star_rating(csv_entry.get("Staffing Rating")),
        quality_measure_star_rating=parse_star_rating(csv_entry.get("QM Rating")),
        long_stay_qm_star_rating=parse_star_rating(csv_entry.get("Long-Stay QM Rating")),
        short_stay_qm_star_rating=parse_star_rating(csv_entry.get("Short-Stay QM Rating")),
        rating_details=_nursing_home_rating_details(csv_entry),
    )


def _home_health_rating_details(csv_entry: Mapping[str, Any]) -> dict[str, Any]:
    services_by_name = {
        "nursing": parse_bool(csv_entry.get("Offers Nursing Care Services")),
        "physical_therapy": parse_bool(csv_entry.get("Offers Physical Therapy Services")),
        "occupational_therapy": parse_bool(csv_entry.get("Offers Occupational Therapy Services")),
        "speech_pathology": parse_bool(csv_entry.get("Offers Speech Pathology Services")),
        "medical_social": parse_bool(csv_entry.get("Offers Medical Social Services")),
        "home_health_aide": parse_bool(csv_entry.get("Offers Home Health Aide Services")),
    }
    details_by_field: dict[str, Any] = {
        "services_offered": {svc: offered for svc, offered in services_by_name.items() if offered is not None},
    }
    cert_date = normalize_text(csv_entry.get("Certification Date"), 32)
    if cert_date:
        details_by_field["certification_date"] = cert_date
    spending_col = (
        "How much Medicare spends on an episode of care at this agency, "
        "compared to Medicare spending across all agencies nationally"
    )
    spending_ratio = parse_float(csv_entry.get(spending_col))
    if spending_ratio is not None:
        details_by_field["medicare_episode_spending_ratio"] = spending_ratio
    return details_by_field


def _parse_home_health_outcomes(
    csv_entry: Mapping[str, Any], ccn: str, dataset_id: str, now: dt.datetime
) -> list[dict[str, Any]]:
    measures: list[dict[str, Any]] = []
    for mid, mname, comp_col, rate_col, denom_col, lo_col, hi_col, fn_col in _HOME_HEALTH_OUTCOME_SPECS:
        comp_text = normalize_raw_text(csv_entry.get(comp_col), 128)
        score_num = parse_float(csv_entry.get(rate_col))
        if comp_text is None and score_num is None:
            continue
        measures.append(
            _base_measure_record(
                facility_type="home_health",
                medicare_ccn=ccn,
                measure_domain="home_health_outcomes",
                measure_id=mid,
                measure_name=mname,
                dataset_id=dataset_id,
                now=now,
                condition_group="readmission_general",
                source_condition="Home Health Outcomes",
                compared_to_national=comp_text,
                performance_tier=normalize_performance_tier(comp_text),
                score_numeric=score_num,
                score_text=normalize_raw_text(csv_entry.get(rate_col), 128),
                denominator=parse_int(csv_entry.get(denom_col)),
                lower_estimate=parse_float(csv_entry.get(lo_col)),
                higher_estimate=parse_float(csv_entry.get(hi_col)),
                footnote=normalize_text(csv_entry.get(fn_col), 128),
            )
        )
    return measures


def parse_home_health_row(
    csv_entry: Mapping[str, Any],
    *,
    dataset_id: str,
    source_modified: str | None,
    import_id: str,
    now: dt.datetime,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    """Parse one Home Health Care Agencies (6jpm-sxkc) row and its clinical outcome measures."""
    ccn = normalize_ccn(csv_entry.get("CMS Certification Number (CCN)"))
    name = normalize_raw_text(csv_entry.get("Provider Name"), 256)
    if not ccn or not name:
        return (None, [])
    quality_stars = parse_star_rating(csv_entry.get("Quality of patient care star rating"))
    facility_by_field = _base_facility_record(
        facility_type="home_health",
        medicare_ccn=ccn,
        facility_name=name,
        dataset_id=dataset_id,
        source_modified=source_modified,
        import_id=import_id,
        now=now,
        address_line1=normalize_raw_text(csv_entry.get("Address"), 256),
        city=normalize_raw_text(csv_entry.get("City/Town") or csv_entry.get("City"), 128),
        state=normalize_state(csv_entry.get("State")),
        zip_code=normalize_zip5(csv_entry.get("ZIP Code")),
        telephone_number=normalize_phone(csv_entry.get("Telephone Number")),
        facility_subtype="Home Health Agency",
        ownership_type=normalize_raw_text(csv_entry.get("Type of Ownership"), 128),
        overall_star_rating=quality_stars,
        overall_rating_footnote=normalize_text(csv_entry.get("Footnote for quality of patient care star rating"), 64),
        quality_measure_star_rating=quality_stars,
        rating_details=_home_health_rating_details(csv_entry),
    )
    return (facility_by_field, _parse_home_health_outcomes(csv_entry, ccn, dataset_id, now))


_HHCAHPS_DOMAIN_SPECS: tuple[tuple[str, str, str], ...] = (
    ("HHCAHPS_SUMMARY", "HHCAHPS Survey Summary Star Rating", "HHCAHPS Survey Summary Star Rating"),
    (
        "HHCAHPS_CARE_OF_PATIENTS",
        "Care of patients (health team gave care in a professional way)",
        "Star Rating for health team gave care in a professional way",
    ),
    (
        "HHCAHPS_COMMUNICATION",
        "Communication between providers and patients",
        "Star Rating for health team communicated well with them",
    ),
    (
        "HHCAHPS_SPECIFIC_CARE",
        "Specific care issues (medicines, pain, and home safety)",
        "Star Rating team discussed medicines, pain, and home safety",
    ),
    (
        "HHCAHPS_OVERALL_CARE",
        "Overall rating of care from home health agency",
        "Star Rating for how patients rated overall care from agency",
    ),
)


def apply_home_health_hhcahps_row(
    csv_entry: Mapping[str, Any],
    facilities_by_key: dict[tuple[str, str], dict[str, Any]],
    *,
    dataset_id: str,
    now: dt.datetime,
) -> list[dict[str, Any]]:
    """Merge HHCAHPS (ccn4-8vby) survey star ratings into home_health facilities."""
    ccn = normalize_ccn(csv_entry.get("CMS Certification Number (CCN)"))
    facility_by_field = facilities_by_key.get(("home_health", ccn)) if ccn else None
    if not ccn or facility_by_field is None:
        return []
    summary_star = parse_star_rating(csv_entry.get("HHCAHPS Survey Summary Star Rating"))
    completed = parse_int(csv_entry.get("Number of completed Surveys"))
    response_rate = parse_float(csv_entry.get("Survey response rate"))
    if summary_star is not None:
        facility_by_field["patient_experience_star_rating"] = summary_star
    if completed is not None:
        facility_by_field["survey_completed_count"] = completed
    if response_rate is not None:
        facility_by_field["survey_response_rate_pct"] = Decimal(str(round(response_rate, 2)))

    hhcahps_stars_by_id: dict[str, float] = {}
    measures: list[dict[str, Any]] = []
    for mid, mname, col_name in _HHCAHPS_DOMAIN_SPECS:
        star_val = parse_star_rating(csv_entry.get(col_name))
        if star_val is None:
            continue
        hhcahps_stars_by_id[mid.lower()] = float(star_val)
        measures.append(
            _base_measure_record(
                facility_type="home_health",
                medicare_ccn=ccn,
                measure_domain="patient_experience",
                measure_id=mid,
                measure_name=mname,
                dataset_id=dataset_id,
                now=now,
                condition_group="patient_experience",
                source_condition="Home Health Patient Survey (HHCAHPS)",
                score_numeric=float(star_val),
                score_text=str(star_val),
                star_rating=star_val,
                denominator=completed,
                patient_count=completed,
            )
        )
    recommend_pct = parse_float(
        csv_entry.get(
            "Percent of patients who reported YES, they would definitely recommend "
            "the home health agency to friends and family"
        )
    )
    if hhcahps_stars_by_id:
        facility_by_field["rating_details"]["hhcahps_stars"] = hhcahps_stars_by_id
    if recommend_pct is not None:
        facility_by_field["rating_details"]["hhcahps_definitely_recommend_pct"] = recommend_pct
    return measures


def _dialysis_rating_details(csv_entry: Mapping[str, Any]) -> dict[str, Any]:
    raw_details_by_field = {
        "esrd_network": normalize_text(csv_entry.get("Network"), 16),
        "five_star_date": normalize_text(csv_entry.get("Five Star Date"), 64),
        "chain_owned": parse_bool(csv_entry.get("Chain Owned")),
        "late_shift": parse_bool(csv_entry.get("Late Shift")),
        "offers_in_center_hd": parse_bool(csv_entry.get("Offers in-center hemodialysis")),
        "offers_peritoneal_dialysis": parse_bool(csv_entry.get("Offers peritoneal dialysis")),
        "offers_home_hd_training": parse_bool(csv_entry.get("Offers home hemodialysis training")),
        "certification_date": normalize_text(csv_entry.get("Certification Date"), 32),
    }
    return {field: val for field, val in raw_details_by_field.items() if val is not None}


def _parse_dialysis_outcomes(
    csv_entry: Mapping[str, Any], ccn: str, dataset_id: str, now: dt.datetime
) -> list[dict[str, Any]]:
    measures: list[dict[str, Any]] = []
    for mid, mname, cat_col, rate_col, count_col, lo_col, hi_col, date_col in _DIALYSIS_OUTCOME_SPECS:
        comp_text = normalize_raw_text(csv_entry.get(cat_col), 128)
        score_num = parse_float(csv_entry.get(rate_col))
        if comp_text is None and score_num is None:
            continue
        start_d, end_d = parse_dialysis_date_range(csv_entry.get(date_col)) if date_col else (None, None)
        patient_count = parse_int(csv_entry.get(count_col)) if count_col else None
        measures.append(
            _base_measure_record(
                facility_type="dialysis",
                medicare_ccn=ccn,
                measure_domain="dialysis_outcomes",
                measure_id=f"DFC_{mid}",
                measure_name=mname,
                dataset_id=dataset_id,
                now=now,
                condition_group="renal",
                source_condition="Dialysis Facility Outcomes",
                compared_to_national=comp_text,
                performance_tier=normalize_performance_tier(comp_text),
                score_numeric=score_num,
                score_text=normalize_raw_text(csv_entry.get(rate_col), 128),
                denominator=patient_count,
                lower_estimate=parse_float(csv_entry.get(lo_col)),
                higher_estimate=parse_float(csv_entry.get(hi_col)),
                patient_count=patient_count,
                start_date=start_d,
                end_date=end_d,
                reporting_year=end_d.year if end_d else None,
            )
        )
    return measures


def parse_dialysis_row(
    csv_entry: Mapping[str, Any],
    *,
    dataset_id: str,
    source_modified: str | None,
    import_id: str,
    now: dt.datetime,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    """Parse one Dialysis Facility (23ew-n7w9) row and its clinical outcome measures."""
    ccn = normalize_ccn(csv_entry.get("CMS Certification Number (CCN)"))
    name = normalize_raw_text(csv_entry.get("Facility Name"), 256)
    if not ccn or not name:
        return (None, [])
    five_star = parse_star_rating(csv_entry.get("Five Star"))
    facility_by_field = _base_facility_record(
        facility_type="dialysis",
        medicare_ccn=ccn,
        facility_name=name,
        dataset_id=dataset_id,
        source_modified=source_modified,
        import_id=import_id,
        now=now,
        address_line1=normalize_raw_text(csv_entry.get("Address Line 1"), 256),
        address_line2=normalize_raw_text(csv_entry.get("Address Line 2"), 256),
        city=normalize_raw_text(csv_entry.get("City/Town") or csv_entry.get("City"), 128),
        state=normalize_state(csv_entry.get("State")),
        zip_code=normalize_zip5(csv_entry.get("ZIP Code")),
        county_name=normalize_raw_text(csv_entry.get("County/Parish") or csv_entry.get("County"), 128),
        telephone_number=normalize_phone(csv_entry.get("Telephone Number")),
        facility_subtype="Dialysis Facility",
        ownership_type=normalize_raw_text(csv_entry.get("Profit or Non-Profit"), 128),
        chain_name=normalize_raw_text(csv_entry.get("Chain Organization"), 256),
        certified_beds=parse_int(csv_entry.get("# of Dialysis Stations")),
        overall_star_rating=five_star,
        overall_rating_footnote=normalize_text(csv_entry.get("Five Star Data Availability Code"), 64),
        quality_measure_star_rating=five_star,
        rating_details=_dialysis_rating_details(csv_entry),
    )
    return (facility_by_field, _parse_dialysis_outcomes(csv_entry, ccn, dataset_id, now))


def parse_hospital_measure_row(
    csv_entry: Mapping[str, Any],
    *,
    measure_domain: str,
    dataset_id: str,
    now: dt.datetime,
) -> dict[str, Any] | None:
    """Parse one hospital clinical measure row (ynj2-r877, 632h-zaca, yv7e-xc69, wkfw-kthe)."""
    ccn = normalize_ccn(csv_entry.get("Facility ID"))
    measure_id = normalize_raw_text(csv_entry.get("Measure ID"), 64)
    measure_name = normalize_raw_text(csv_entry.get("Measure Name"), 512)
    if not ccn or not measure_id or not measure_name:
        return None
    source_condition = normalize_raw_text(csv_entry.get("Condition"), 128)
    compared_to_national = normalize_raw_text(csv_entry.get("Compared to National"), 128)
    end_date = parse_date(csv_entry.get("End Date"))
    return _base_measure_record(
        facility_type="hospital",
        medicare_ccn=ccn,
        measure_domain=measure_domain,
        measure_id=measure_id,
        measure_name=measure_name,
        dataset_id=dataset_id,
        now=now,
        condition_group=classify_condition_group(measure_id, measure_name, source_condition, measure_domain),
        source_condition=source_condition,
        compared_to_national=compared_to_national,
        performance_tier=normalize_performance_tier(compared_to_national),
        score_numeric=parse_float(csv_entry.get("Score")),
        score_text=normalize_raw_text(csv_entry.get("Score"), 128),
        denominator=parse_int(csv_entry.get("Denominator") or csv_entry.get("Sample")),
        lower_estimate=parse_float(csv_entry.get("Lower Estimate")),
        higher_estimate=parse_float(csv_entry.get("Higher Estimate")),
        patient_count=parse_int(csv_entry.get("Number of Patients")),
        patients_returned=parse_int(csv_entry.get("Number of Patients Returned")),
        footnote=normalize_text(csv_entry.get("Footnote"), 128),
        start_date=parse_date(csv_entry.get("Start Date")),
        end_date=end_date,
        reporting_year=end_date.year if end_date else None,
    )


def _parse_asc_measures(
    csv_entry: Mapping[str, Any], ccn: str, year: int | None, dataset_id: str, now: dt.datetime
) -> list[dict[str, Any]]:
    measures: list[dict[str, Any]] = []
    for mid, mname, cond_group in _ASC_RATE_MEASURES:
        raw_rate = csv_entry.get(f"{mid} Rate*") if f"{mid} Rate*" in csv_entry else csv_entry.get(f"{mid} Rate")
        score_num = parse_float(raw_rate)
        footnote = normalize_text(csv_entry.get(f"{mid} Footnote"), 128)
        if score_num is None and footnote is None:
            continue
        measures.append(
            _base_measure_record(
                facility_type="asc",
                medicare_ccn=ccn,
                measure_domain="asc_quality",
                measure_id=mid,
                measure_name=mname,
                dataset_id=dataset_id,
                now=now,
                condition_group=cond_group,
                source_condition="Ambulatory Surgical Center Quality",
                score_numeric=score_num,
                score_text=normalize_raw_text(raw_rate, 128),
                footnote=footnote,
                reporting_year=year,
            )
        )
    for mid, mname, cond_group, rate_col in _ASC_RSHV_MEASURES:
        comp_text = normalize_raw_text(csv_entry.get(f"{mid} Performance Category"), 128)
        score_num = parse_float(csv_entry.get(rate_col))
        cases = parse_int(csv_entry.get(f"{mid} Total Cases"))
        if score_num is None and comp_text is None and cases is None:
            continue
        measures.append(
            _base_measure_record(
                facility_type="asc",
                medicare_ccn=ccn,
                measure_domain="asc_quality",
                measure_id=mid,
                measure_name=mname,
                dataset_id=dataset_id,
                now=now,
                condition_group=cond_group,
                source_condition="Ambulatory Surgical Center Quality",
                compared_to_national=comp_text,
                performance_tier=normalize_performance_tier(comp_text),
                score_numeric=score_num,
                score_text=normalize_raw_text(csv_entry.get(rate_col), 128),
                denominator=cases,
                lower_estimate=parse_float(csv_entry.get(f"{mid} Interval Lower Limit")),
                higher_estimate=parse_float(csv_entry.get(f"{mid} Interval Upper Limit")),
                patient_count=cases,
                footnote=normalize_text(csv_entry.get(f"{mid} Footnote"), 128),
                reporting_year=year,
            )
        )
    return measures


def parse_asc_quality_row(
    csv_entry: Mapping[str, Any],
    *,
    dataset_id: str,
    source_modified: str | None,
    import_id: str,
    now: dt.datetime,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    """Parse one Ambulatory Surgical Center Quality Measures (4jcv-atw7) wide row."""
    ccn = normalize_ccn(csv_entry.get("Facility ID"))
    name = normalize_raw_text(csv_entry.get("Facility Name"), 256)
    if not ccn or not name:
        return (None, [])
    year = parse_int(csv_entry.get("Year"))
    facility_by_field = _base_facility_record(
        facility_type="asc",
        medicare_ccn=ccn,
        facility_name=name,
        dataset_id=dataset_id,
        source_modified=source_modified,
        import_id=import_id,
        now=now,
        source_npi=normalize_npi(csv_entry.get("NPI")),
        city=normalize_raw_text(csv_entry.get("City/Town") or csv_entry.get("City"), 128),
        state=normalize_state(csv_entry.get("State")),
        zip_code=normalize_zip5(csv_entry.get("ZIP Code")),
        facility_subtype="Ambulatory Surgical Center",
        rating_details={"reporting_year": year} if year is not None else {},
    )
    return (facility_by_field, _parse_asc_measures(csv_entry, ccn, year, dataset_id, now))


def _detect_csv_encoding(path: str) -> str:
    try:
        with open(path, encoding="utf-8-sig", newline="") as handle:
            chars_read = 0
            while chunk := handle.read(1 << 20):
                chars_read += len(chunk)
        return "utf-8-sig" if chars_read >= 0 else "utf-8-sig"
    except UnicodeDecodeError:
        return "cp1252"


def open_csv_dict_reader(path: str):
    """Open a downloaded CMS CSV with full-file UTF-8-SIG validation and CP1252 fallback."""
    encoding = _detect_csv_encoding(path)
    errors = "strict" if encoding == "utf-8-sig" else "replace"
    handle = open(path, encoding=encoding, errors=errors, newline="")
    return handle, csv.DictReader(handle)
