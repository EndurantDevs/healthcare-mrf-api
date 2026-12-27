# Illinois physician profiles (IDFPR)

The `illinois-idfpr-profile` managed importer reads the official public
[Illinois IDFPR physician licensing dataset](https://data.illinois.gov/resource/pzzh-kp68.csv)
and public [IDFPR physician profile pages](https://idfprapps.illinois.gov/applications/professionprofile/default.aspx).
Coverage is active individual `MEDICAL BOARD` / `LICENSED PHYSICIAN AND SURGEON`
licenses (`036######`), bound deterministically against a read-only snapshot of
Illinois `npi_taxonomy` occurrences (individual providers in the NUCC Allopathic
& Osteopathic Physicians grouping with exact legal name match).

The importer extracts:
- **Licenses (`state_licensure_record`)** from the official Socrata roster (`license_number`, `license_status`, `original_issue_date`, `effective_date`, `expiration_date`).
- **Education (`education_history`)** and **Training (`postgraduate_training`)** from IDFPR Tab 3 (Education).
- **Languages (`language`)** and **Hospital Affiliations (`staff_privilege`)** from IDFPR Tab 1 (Practice Info).
- **Board Certifications (`board_certification`)** from IDFPR Tab 4 (Specialty Certification).

All profile assertions retain their original source provenance. Missing dates do
not establish current enrollment, completion, privileges, or certification
validity. Unmatched, ambiguous, or conflicting license/NPI identities retain
their source records with `npi = NULL` and never publish under a guessed NPI.

## Run and verify

Submit runs through the managed import API (`illinois-idfpr-profile`); standalone
CLI execution is disabled.

- Bounded validation preview (non-publishing): `{"max_providers": 100}`
- Fast roster-only licensure pass: `{"skip_profile_tabs": true}`
- Full active physician run (all tabs): `{}`
- Resume after interruption: `{"resume_from": "<profile-run-id>"}`

Artifacts are retained under `/work/illinois-idfpr/<profile-run-id>` (override
the shared work root via `HLTHPRT_WORK_ROOT`). The worker defaults to `512Mi` memory
request, `4Gi` limit, and a 24-hour ARQ timeout.
