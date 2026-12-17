# CMS Care Compare Star Ratings & Clinical Outcomes Import

## Purpose
Imports public CMS Care Compare facility star ratings, patient survey (HCAHPS / HHCAHPS) ratings, clinical outcomes (complications, mortality, unplanned readmissions, timely & effective care, outpatient imaging efficiency, and Ambulatory Surgical Center quality), and materializes CCN-to-NPI and `hospital_price_hospital`-to-CCN crosswalks.

## Command
```bash
python main.py start cms-star-ratings [--test] [--force] [--check-only]
python main.py worker process.CMSStarRatings --burst
python main.py start cms-star-ratings-relink
```

Publish is handled during worker shutdown. Using `--test` requires setting `HLTHPRT_TEST_DATABASE_SUFFIX` so sampled test imports target a dedicated test database and never overwrite live Care Compare tables.

## Monthly Freshness Check
The importer is designed to run on a monthly freshness schedule. Before downloading any CSVs, it inspects CMS Provider Data Catalog metadata (`modified`, `downloadURL`, and `HEAD` `ETag`/`Last-Modified`) for all 11 datasets against `mrf.cms_care_compare_source_state`. When all 11 datasets are unchanged (and `--force` is not set), it updates `checked_at` and exits cleanly without downloading or swapping tables.

## Source Datasets (`https://data.cms.gov/provider-data/data.json`)
- `xubh-q36u` — Hospital General Information (overall 1–5 stars + MORT/Safety/READM/PtExp/TE measure group counts)
- `dgck-syfz` — Patient survey (HCAHPS) - Hospital (summary & domain 1–5 stars)
- `4pq5-n9py` — Provider Information - Nursing Homes / SNF (Overall, Health Inspection, Staffing, QM, Long/Short-Stay QM 1–5 stars)
- `6jpm-sxkc` — Home Health Care Agencies (Quality of Patient Care 1–5 half-star rating + DTC/PPR/PPH outcomes)
- `ccn4-8vby` — Home Health Care - Patient Survey (HHCAHPS) (HHCAHPS summary & domain 1–5 stars)
- `23ew-n7w9` — Dialysis Facility - Listing by Facility (Five-Star rating + survival/hospitalization/readmission/infection/fistula outcomes)
- `ynj2-r877` — Complications and Deaths - Hospital (Hip/Knee replacement, CABG, AMI, Heart Failure, COPD, Pneumonia, Stroke, PSI safety)
- `632h-zaca` — Unplanned Hospital Visits - Hospital (30-day readmissions, EDAC return days, OP-32/35/36)
- `yv7e-xc69` — Timely and Effective Care - Hospital (Sepsis SEP-1, colonoscopy follow-up OP-29, cataract OP-31, ED wait times)
- `wkfw-kthe` — Outpatient Imaging Efficiency - Hospital (OP-8, OP-10, OP-13, OP-39)
- `4jcv-atw7` — Ambulatory Surgical Center Quality Measures - Facility (ASC-1..4, ASC-9 colonoscopy, ASC-11 cataract, ASC-12/17/18/19, with direct NPI)

## Main Tables
- `mrf.cms_care_compare_source_state`
- `mrf.cms_care_compare_facility`
- `mrf.cms_care_compare_measure`
- `mrf.cms_care_compare_npi_link`
- `mrf.cms_care_compare_hospital_price_link`
