# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Shared control-plane registry constants for provider profile importers."""

from __future__ import annotations

from typing import Any

PROFILE_SOURCES: dict[str, dict[str, str]] = {
    "cms-doctors": {"source_key": "cms-doctors", "display_name": "CMS Doctors & Clinicians"},
    "cms-order-referring": {"source_key": "cms-order-referring", "display_name": "CMS Order & Referring"},
    "cms-open-payments-trials": {
        "source_key": "cms-open-payments-trials",
        "display_name": "CMS Open Payments Clinical Trials",
    },
    "florida-mqa-profile": {"source_key": "florida-mqa", "display_name": "Florida MQA"},
    "massachusetts-borim-profile": {"source_key": "massachusetts-borim", "display_name": "Massachusetts BORIM"},
    "kentucky-kbml-profile": {"source_key": "kentucky-kbml", "display_name": "Kentucky KBML"},
    "tennessee-tdh-profile": {"source_key": "tennessee-tdh", "display_name": "Tennessee TDH"},
    "rhode-island-doh-profile": {"source_key": "rhode-island-doh", "display_name": "Rhode Island DOH"},
    "new-york-nypp-profile": {"source_key": "new-york-nypp", "display_name": "New York Physician Profile"},
    "illinois-idfpr-profile": {"source_key": "illinois-idfpr", "display_name": "Illinois IDFPR"},
    "texas-tmb-profile": {"source_key": "texas-tmb", "display_name": "Texas Medical Board"},
    "washington-doh-profile": {"source_key": "washington-doh", "display_name": "Washington DOH"},
    "connecticut-dcp-profile": {"source_key": "connecticut-dcp", "display_name": "Connecticut DPH/DCP"},
    "colorado-dora-profile": {"source_key": "colorado-dora", "display_name": "Colorado DORA"},
    "virginia-bom-profile": {"source_key": "virginia-bom", "display_name": "Virginia Board of Medicine"},
    "new-jersey-njhcp-profile": {"source_key": "new-jersey-njhcp", "display_name": "New Jersey NJHCP"},
    "maryland-mbp-profile": {"source_key": "maryland-mbp", "display_name": "Maryland Board of Physicians"},
    "alabama-albme-profile": {"source_key": "alabama-albme", "display_name": "Alabama ALBME"},
    "delaware-dpr-profile": {"source_key": "delaware-dpr", "display_name": "Delaware DPR"},
    "oregon-omb-profile": {"source_key": "oregon-omb", "display_name": "Oregon OMB"},
    "kansas-ksbha-profile": {"source_key": "kansas-ksbha", "display_name": "Kansas KSBHA"},
}

STATE_PROFILE_JOB_ADAPTERS: dict[str, dict[str, Any]] = {
    "florida-mqa-profile": {
        "queue": "arq:FloridaMQAProfile",
        "function": "control_single_job_start",
        "payload": "control_wrapped_kwargs",
        "target_module": "process.florida_mqa_profile",
        "target_function": "process_data",
    },
    "massachusetts-borim-profile": {
        "queue": "arq:MassachusettsBORIMProfile",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.massachusetts_profile",
        "target_function": "import_profiles",
    },
    "kentucky-kbml-profile": {
        "queue": "arq:KentuckyKBMLProfile",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.kentucky_profile",
        "target_function": "import_profiles",
    },
    "tennessee-tdh-profile": {
        "queue": "arq:TennesseeTDHProfile",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.tennessee_profile",
        "target_function": "import_profiles",
    },
    "rhode-island-doh-profile": {
        "queue": "arq:RhodeIslandDOHProfile",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.rhode_island_profile",
        "target_function": "import_profiles",
    },
    "new-york-nypp-profile": {
        "queue": "arq:NewYorkNYPPProfile",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.new_york_profile",
        "target_function": "import_profiles",
    },
    "illinois-idfpr-profile": {
        "queue": "arq:IllinoisIDFPRProfile",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.illinois_profile",
        "target_function": "import_profiles",
    },
    "texas-tmb-profile": {
        "queue": "arq:TexasTMBProfile",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.texas_profile",
        "target_function": "import_profiles",
    },
    "washington-doh-profile": {
        "queue": "arq:WashingtonDOHProfile",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.washington_profile",
        "target_function": "import_profiles",
    },
    "connecticut-dcp-profile": {
        "queue": "arq:ConnecticutDCPProfile",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.connecticut_profile",
        "target_function": "import_profiles",
    },
    "colorado-dora-profile": {
        "queue": "arq:ColoradoDORAProfile",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.colorado_profile",
        "target_function": "import_profiles",
    },
    "virginia-bom-profile": {
        "queue": "arq:VirginiaBOMProfile",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.virginia_profile",
        "target_function": "import_profiles",
    },
    "new-jersey-njhcp-profile": {
        "queue": "arq:NewJerseyNJHCPProfile",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.new_jersey_profile",
        "target_function": "import_profiles",
    },
    "maryland-mbp-profile": {
        "queue": "arq:MarylandMBPProfile",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.maryland_profile",
        "target_function": "import_profiles",
    },
    "alabama-albme-profile": {
        "queue": "arq:AlabamaALBMEProfile",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.alabama_profile",
        "target_function": "import_profiles",
    },
    "delaware-dpr-profile": {
        "queue": "arq:DelawareDPRProfile",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.delaware_profile",
        "target_function": "import_profiles",
    },
    "oregon-omb-profile": {
        "queue": "arq:OregonOMBProfile",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.oregon_profile",
        "target_function": "import_profiles",
    },
    "kansas-ksbha-profile": {
        "queue": "arq:KansasKSBHAProfile",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.kansas_profile",
        "target_function": "import_profiles",
    },
    "cms-order-referring": {
        "queue": "arq:CMSOrderReferring",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.cms_order_referring",
        "target_function": "import_profiles",
    },
    "cms-open-payments-trials": {
        "queue": "arq:CMSOpenPaymentsTrials",
        "function": "control_single_job_start",
        "payload": "control_wrapped",
        "target_module": "process.cms_open_payments_trials",
        "target_function": "import_profiles",
    },
}

STATE_PROFILE_CANCELABLE_IMPORTERS: frozenset[str] = frozenset(
    {
        "new-york-nypp-profile",
        "tennessee-tdh-profile",
        "rhode-island-doh-profile",
        "massachusetts-borim-profile",
        "kentucky-kbml-profile",
        "illinois-idfpr-profile",
        "texas-tmb-profile",
        "washington-doh-profile",
        "connecticut-dcp-profile",
        "colorado-dora-profile",
        "virginia-bom-profile",
        "new-jersey-njhcp-profile",
        "maryland-mbp-profile",
        "alabama-albme-profile",
        "delaware-dpr-profile",
        "oregon-omb-profile",
        "kansas-ksbha-profile",
        "cms-order-referring",
        "cms-open-payments-trials",
    }
)

STATE_PROFILE_PROVIDER_IMPORTERS: frozenset[str] = frozenset(STATE_PROFILE_JOB_ADAPTERS)
