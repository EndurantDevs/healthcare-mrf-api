# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Canonical v5.0 CMS episode catalog, specialty gates, HCPCS matchers, and facility affiliation maps."""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass

PCP_CHRONIC_SPECS: frozenset[str] = frozenset(
    {
        "internal medicine",
        "family practice",
        "family medicine",
        "general practice",
        "geriatric medicine",
        "hospitalist",
        "nurse practitioner",
        "physician assistant",
        "cardiology",
        "interventional cardiology",
        "clinical cardiac electrophysiology",
        "advanced heart failure and transplant cardiology",
        "pulmonary disease",
        "critical care (intensivists)",
        "nephrology",
        "endocrinology",
        "hematology-oncology",
        "medical oncology",
        "hematology",
        "rheumatology",
        "infectious disease",
        "neurology",
        "gastroenterology",
        "preventive medicine",
        "osteopathic manipulative medicine",
    }
)

TPCC_SPECS: frozenset[str] = frozenset(
    {
        "internal medicine",
        "family practice",
        "family medicine",
        "general practice",
        "geriatric medicine",
        "nurse practitioner",
        "physician assistant",
        "preventive medicine",
        "osteopathic manipulative medicine",
        "cardiology",
        "endocrinology",
        "pulmonary disease",
        "nephrology",
        "rheumatology",
    }
)

MSPB_SPECS: frozenset[str] = PCP_CHRONIC_SPECS | frozenset(
    {
        "general surgery",
        "orthopedic surgery",
        "neurosurgery",
        "vascular surgery",
        "thoracic surgery",
        "cardiac surgery",
        "colorectal surgery (proctology)",
        "urology",
        "emergency medicine",
        "obstetrics & gynecology",
        "surgical oncology",
    }
)

ORTHO_JOINT_SPECS: frozenset[str] = frozenset({"orthopedic surgery", "sports medicine", "hand surgery"})


@dataclass(frozen=True)
class EpisodeDefinition:
    """Canonical definition for one CMS clinical episode profile."""

    episode_key: str
    episode_label: str
    episode_category: str
    measure_suffix: str
    eligible_specialties: frozenset[str]
    util_categories: tuple[str, ...] = ()
    hcpcs_ranges: tuple[tuple[int, int], ...] = ()
    hcpcs_codes: frozenset[str] = frozenset()
    complication_ec_measure: str | None = None
    complication_grp_measure: str | None = None

    @property
    def is_procedural(self) -> bool:
        """Return True when this episode represents a surgical or procedural care episode."""
        return self.episode_category == "procedural"

    @property
    def ec_cost_measure_cd(self) -> str:
        """Return the CMS clinician-level ADMIN cost measure code for this episode."""
        return f"COST_EC_{self.measure_suffix}"

    @property
    def grp_cost_measure_cd(self) -> str:
        """Return the CMS group-level ADMIN cost measure code for this episode."""
        return f"COST_GRP_{self.measure_suffix}"


EPISODE_DEFINITIONS: tuple[EpisodeDefinition, ...] = (
    EpisodeDefinition(
        episode_key="cataract",
        episode_label="Routine Cataract Removal with IOL Implantation",
        episode_category="procedural",
        measure_suffix="COST_IOL_1_overall",
        eligible_specialties=frozenset({"ophthalmology", "optometry"}),
        util_categories=("Cataract surgery",),
        hcpcs_ranges=((66820, 66999),),
    ),
    EpisodeDefinition(
        episode_key="colonoscopy",
        episode_label="Screening / Surveillance Colonoscopy",
        episode_category="procedural",
        measure_suffix="COST_SSC_1_overall",
        eligible_specialties=frozenset({"gastroenterology", "colorectal surgery (proctology)", "general surgery"}),
        util_categories=("Colonoscopy",),
        hcpcs_codes=frozenset({"G0105", "G0121"}),
        hcpcs_ranges=((45378, 45398),),
    ),
    EpisodeDefinition(
        episode_key="knee_arthroplasty",
        episode_label="Elective Primary Knee Arthroplasty",
        episode_category="procedural",
        measure_suffix="COST_KA_1_overall",
        eligible_specialties=frozenset({"orthopedic surgery", "sports medicine"}),
        util_categories=("Knee replacement",),
        hcpcs_codes=frozenset({"27446", "27447"}),
        complication_ec_measure="MIPS_EC_480_overall",
        complication_grp_measure="MIPS_GRP_480_overall",
    ),
    EpisodeDefinition(
        episode_key="hip_arthroplasty",
        episode_label="Elective Primary Hip Arthroplasty",
        episode_category="procedural",
        measure_suffix="COST_PHA_1_overall",
        eligible_specialties=frozenset({"orthopedic surgery", "sports medicine"}),
        util_categories=("Hip replacement",),
        hcpcs_codes=frozenset({"27130", "27132"}),
        complication_ec_measure="MIPS_EC_480_overall",
        complication_grp_measure="MIPS_GRP_480_overall",
    ),
    EpisodeDefinition(
        episode_key="spine_fusion",
        episode_label="Lumbar Spine Fusion & Decompression",
        episode_category="procedural",
        measure_suffix="COST_LSFDD_1_overall",
        eligible_specialties=frozenset({"orthopedic surgery", "neurosurgery"}),
        util_categories=("Spinal fusion", "Laminectomy or laminotomy (partial removal of spine bones)"),
        hcpcs_ranges=((22532, 22899), (63001, 63091)),
    ),
    EpisodeDefinition(
        episode_key="elective_pci",
        episode_label="Elective Outpatient Percutaneous Coronary Intervention (PCI)",
        episode_category="procedural",
        measure_suffix="COST_EOPCI_1_overall",
        eligible_specialties=frozenset({"interventional cardiology", "cardiology"}),
        hcpcs_ranges=((92920, 92944),),
    ),
    EpisodeDefinition(
        episode_key="hernia_repair",
        episode_label="Femoral or Inguinal Hernia Repair",
        episode_category="procedural",
        measure_suffix="COST_FIHR_1_overall",
        eligible_specialties=frozenset({"general surgery", "colorectal surgery (proctology)"}),
        util_categories=("Hernia repair (minimally invasive)", "Hernia repair - groin (open)"),
        hcpcs_ranges=((49505, 49659),),
    ),
    EpisodeDefinition(
        episode_key="breast_surgery",
        episode_label="Lumpectomy, Partial Mastectomy, Simple Mastectomy",
        episode_category="procedural",
        measure_suffix="COST_LPMSM_1_overall",
        eligible_specialties=frozenset({"general surgery", "surgical oncology", "plastic and reconstructive surgery"}),
        util_categories=("Mastectomy",),
        hcpcs_ranges=((19301, 19307),),
    ),
    EpisodeDefinition(
        episode_key="melanoma",
        episode_label="Melanoma Resection",
        episode_category="procedural",
        measure_suffix="COST_MR_1_overall",
        eligible_specialties=frozenset(
            {
                "dermatology",
                "surgical oncology",
                "general surgery",
                "plastic and reconstructive surgery",
                "otolaryngology",
            }
        ),
        util_categories=("Melanoma (skin cancer) excision",),
        hcpcs_ranges=((11600, 11646),),
    ),
    EpisodeDefinition(
        episode_key="kidney_stone",
        episode_label="Renal or Ureteral Stone Surgical Treatment",
        episode_category="procedural",
        measure_suffix="COST_RUSST_1_overall",
        eligible_specialties=frozenset({"urology"}),
        hcpcs_codes=frozenset({"50080", "50081", "50590", "52352", "52353", "52356"}),
    ),
    EpisodeDefinition(
        episode_key="cabg",
        episode_label="Non-Emergent Coronary Artery Bypass Graft (CABG)",
        episode_category="procedural",
        measure_suffix="COST_NECABG_1_overall",
        eligible_specialties=frozenset({"cardiac surgery", "thoracic surgery"}),
        hcpcs_ranges=((33510, 33536),),
    ),
    EpisodeDefinition(
        episode_key="colon_rectal",
        episode_label="Colon and Rectal Resection",
        episode_category="procedural",
        measure_suffix="COST_CRR_1_overall",
        eligible_specialties=frozenset({"colorectal surgery (proctology)", "general surgery", "surgical oncology"}),
        hcpcs_codes=frozenset({"45395", "45397"}),
        hcpcs_ranges=((44140, 44160), (44204, 44212), (45110, 45126)),
    ),
    EpisodeDefinition(
        episode_key="limb_revasc",
        episode_label="Revascularization for Lower Extremity Chronic Critical Limb Ischemia",
        episode_category="procedural",
        measure_suffix="COST_CCLI_1_overall",
        eligible_specialties=frozenset(
            {"vascular surgery", "interventional cardiology", "interventional radiology", "cardiology"}
        ),
        hcpcs_ranges=((37220, 37235),),
    ),
    EpisodeDefinition(
        episode_key="hemodialysis_access",
        episode_label="Hemodialysis Access Creation",
        episode_category="procedural",
        measure_suffix="COST_HAC_1_overall",
        eligible_specialties=frozenset(
            {"vascular surgery", "general surgery", "interventional radiology", "nephrology"}
        ),
        hcpcs_ranges=((36818, 36833),),
    ),
    EpisodeDefinition(
        episode_key="diabetes",
        episode_label="Diabetes Management",
        episode_category="chronic_acute",
        measure_suffix="COST_D_1_overall",
        eligible_specialties=frozenset(
            {
                "endocrinology",
                "internal medicine",
                "family practice",
                "family medicine",
                "general practice",
                "geriatric medicine",
                "nurse practitioner",
                "physician assistant",
            }
        ),
    ),
    EpisodeDefinition(
        episode_key="asthma_copd",
        episode_label="Asthma / COPD Management",
        episode_category="chronic_acute",
        measure_suffix="COST_ACOPD_1_overall",
        eligible_specialties=frozenset(
            {
                "pulmonary disease",
                "allergy/immunology",
                "internal medicine",
                "family practice",
                "family medicine",
                "general practice",
                "geriatric medicine",
                "nurse practitioner",
                "physician assistant",
            }
        ),
    ),
    EpisodeDefinition(
        episode_key="copd_exacerbation",
        episode_label="Inpatient COPD Exacerbation",
        episode_category="chronic_acute",
        measure_suffix="COST_COPDE_1_overall",
        eligible_specialties=frozenset(
            {
                "pulmonary disease",
                "critical care (intensivists)",
                "hospitalist",
                "internal medicine",
                "family practice",
                "emergency medicine",
            }
        ),
    ),
    EpisodeDefinition(
        episode_key="sepsis",
        episode_label="Sepsis Inpatient Episode",
        episode_category="chronic_acute",
        measure_suffix="COST_S_1_overall",
        eligible_specialties=frozenset(
            {
                "hospitalist",
                "critical care (intensivists)",
                "infectious disease",
                "internal medicine",
                "emergency medicine",
                "pulmonary disease",
            }
        ),
    ),
    EpisodeDefinition(
        episode_key="stroke_ich",
        episode_label="Intracranial Hemorrhage or Cerebral Infarction",
        episode_category="chronic_acute",
        measure_suffix="COST_IHCI_1_overall",
        eligible_specialties=frozenset(
            {
                "neurology",
                "neurosurgery",
                "hospitalist",
                "critical care (intensivists)",
                "internal medicine",
                "emergency medicine",
            }
        ),
    ),
    EpisodeDefinition(
        episode_key="lower_gi_hemorrhage",
        episode_label="Lower Gastrointestinal Hemorrhage",
        episode_category="chronic_acute",
        measure_suffix="COST_LGH_1_overall",
        eligible_specialties=frozenset(
            {
                "gastroenterology",
                "hospitalist",
                "internal medicine",
                "general surgery",
                "colorectal surgery (proctology)",
            }
        ),
    ),
)

EPISODE_BY_KEY: dict[str, EpisodeDefinition] = {ep.episode_key: ep for ep in EPISODE_DEFINITIONS}
EPISODE_BY_SUFFIX: dict[str, EpisodeDefinition] = {ep.measure_suffix: ep for ep in EPISODE_DEFINITIONS}
PROCEDURAL_EPISODE_KEYS: frozenset[str] = frozenset(ep.episode_key for ep in EPISODE_DEFINITIONS if ep.is_procedural)

SUFFIX_TO_SPECS: dict[str, frozenset[str]] = {
    **{ep.measure_suffix: ep.eligible_specialties for ep in EPISODE_DEFINITIONS},
    "TPCC_1_overall": TPCC_SPECS,
    "MSPB_1_overall": MSPB_SPECS,
}

ADMIN_EC_CLINICAL_MEASURES: frozenset[str] = frozenset({"MIPS_EC_480_overall"})
ADMIN_GRP_CLINICAL_MEASURES: frozenset[str] = frozenset(
    {"MIPS_GRP_479_overall", "MIPS_GRP_484_overall", "MIPS_GRP_480_overall"}
)

_FACILITY_AFFILIATION_TYPE_MAP: dict[str, str] = {
    "hospital": "hospital",
    "home health agency": "home_health",
    "nursing home": "nursing_home",
    "dialysis facility": "dialysis",
    "hospice": "hospice",
    "inpatient rehabilitation facility": "irf",
    "long-term care hospital": "ltch",
    "ambulatory surgical center": "asc",
}
_FIVE_DIGIT_CODE_RE = re.compile(r"^[0-9]{5}$")


def normalize_facility_affiliation_type(raw_type: str | None) -> str | None:
    """Normalize CMS Facility_Affiliation.csv facility_type to cms_care_compare_facility naming."""
    cleaned = str(raw_type or "").strip().lower()
    if not cleaned:
        return None
    return _FACILITY_AFFILIATION_TYPE_MAP.get(cleaned)


def normalize_medicare_ccn(raw_ccn: str | None) -> str | None:
    """Normalize CMS CCN (zero-padding 1..5 digit numeric hospital/facility CCNs to 6 chars)."""
    cleaned = str(raw_ccn or "").strip().upper()
    if not cleaned:
        return None
    if cleaned.isdigit() and len(cleaned) < 6:
        return cleaned.zfill(6)
    return cleaned[:16]


def is_expected_admin_lower_is_better(measure_cd: str, entity_type: str) -> bool:
    """Return True when a CMS ADMIN measure code is an allowed v5.0 lower-is-better measure."""
    if entity_type == "ec":
        return measure_cd.startswith("COST_EC_") or measure_cd in ADMIN_EC_CLINICAL_MEASURES
    if entity_type == "grp":
        return measure_cd.startswith("COST_GRP_") or measure_cd in ADMIN_GRP_CLINICAL_MEASURES
    return False


def match_episode_keys_for_codes(procedure_codes: Sequence[tuple[str, str] | str]) -> list[str]:
    """Return sorted canonical episode_keys matching any requested CPT/HCPCS procedure code."""
    normalized_codes: list[str] = []
    for entry in procedure_codes:
        raw_code = entry[1] if isinstance(entry, tuple) and len(entry) >= 2 else entry
        code = str(raw_code or "").strip().upper()
        if code:
            normalized_codes.append(code)
    if not normalized_codes:
        return []
    matched_keys: list[str] = []
    for ep in EPISODE_DEFINITIONS:
        if not ep.hcpcs_codes and not ep.hcpcs_ranges:
            continue
        for code in normalized_codes:
            if code in ep.hcpcs_codes:
                matched_keys.append(ep.episode_key)
                break
            if ep.hcpcs_ranges and _FIVE_DIGIT_CODE_RE.fullmatch(code):
                num = int(code)
                if any(lo <= num <= hi for lo, hi in ep.hcpcs_ranges):
                    matched_keys.append(ep.episode_key)
                    break
    return matched_keys


def _sql_quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def sql_string_set(values: frozenset[str] | tuple[str, ...]) -> str:
    """Render a deterministic SQL string literal tuple for IN (...) predicates."""
    return ", ".join(_sql_quote(val) for val in sorted(values))


def procedural_episode_code_pairs() -> tuple[tuple[str, str], ...]:
    """Return deduplicated (code, episode_key) pairs matching procedural_episode_case_sql precedence."""
    seen_codes: set[str] = set()
    pairs: list[tuple[str, str]] = []
    for ep in EPISODE_DEFINITIONS:
        if not ep.is_procedural:
            continue
        for code in sorted(ep.hcpcs_codes):
            normalized = code.strip().upper()
            if normalized and normalized not in seen_codes:
                seen_codes.add(normalized)
                pairs.append((normalized, ep.episode_key))
        for lo, hi in ep.hcpcs_ranges:
            for num in range(lo, hi + 1):
                code = f"{num:05d}"
                if code not in seen_codes:
                    seen_codes.add(code)
                    pairs.append((code, ep.episode_key))
    return tuple(pairs)


def procedural_episode_case_sql(code_col: str = "reported_code") -> str:
    """Render SQL CASE expression mapping Part B reported_code to one of the 14 procedural episode_keys."""
    branches: list[str] = []
    for ep in EPISODE_DEFINITIONS:
        if not ep.is_procedural:
            continue
        conds: list[str] = []
        if ep.hcpcs_codes:
            conds.append(f"{code_col} IN ({sql_string_set(ep.hcpcs_codes)})")
        if ep.hcpcs_ranges:
            range_parts = " OR ".join(f"{code_col}::int BETWEEN {lo} AND {hi}" for lo, hi in ep.hcpcs_ranges)
            conds.append(f"(CASE WHEN {code_col} ~ '^[0-9]{{5}}$' THEN ({range_parts}) ELSE FALSE END)")
        if conds:
            branches.append(f"WHEN {' OR '.join(conds)} THEN {_sql_quote(ep.episode_key)}")
    return "CASE\n                " + "\n                ".join(branches) + "\n            END"
