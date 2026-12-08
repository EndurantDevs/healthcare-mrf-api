# Parkview Signature Care Provider Directory

The `parkview-signature-care-directory` source imports the published Parkview Signature Care multi-network medical provider directory PDF into the `M5` FHIR Plan-Net resource surface (`Location`, `Organization`, `OrganizationAffiliation`, `Practitioner`, `PractitionerRole`).

No account, API key, or rotating egress proxy is required. Acquisition runs directly over verified HTTPS against the allow-listed hosts `www.parkview.com` and `parkviewhealth.bynder.com`.

## Network coverage

Parkview Signature Care publishes two regional medical networks managed under `Organization/parkview-signature-care-payer` (**Parkview Signature Care**):

- `SIGNATURE_CARE_PPO` (`parkview-signature-care-ppo-network`): **Parkview Signature Care PPO** — includes all participating hospitals, ancillary/specialty facilities, and participating clinicians in the official directory PDF.
- `SIGNATURE_CARE_EPO` (`parkview-signature-care-epo-network`): **Parkview Signature Care EPO** — includes hospitals and specialty facilities explicitly flagged `* >` (`EPO Facility` in the directory footer legend) plus all participating clinicians.

## Acquisition, PDF parsing, NPI resolution, and retry flow

1. **Verified direct PDF discovery and download**: Capture fetches the Parkview provider directory page (`https://www.parkview.com/parkview-employer-solutions/employees/health-plans/provider-directory`), extracts the live Bynder `SignatureCareProviderDirectory` PDF link (strictly validated against `ALLOWED_HOSTS`, falling back to the canonical Bynder PDF URL only when no matching link is present), and downloads the full PDF with bounded size checks and `%PDF-` magic validation.
2. **Coordinate-aware pure-Python PDF parser**: Using Python stdlib `zlib` and exact PDF text-matrix/graphics-state tracking (`BT`/`ET`/`q`/`Q`/`Tm`/`Td`/`TD`/`Tf`/`Tj`/`TJ`) plus horizontal row separators, the parser extracts all four structured sections without external PDF dependencies:
   - **Participating Hospitals List and Mental Health Facilities** (3-column card layout with `* >` EPO markers)
   - **Facilities by Specialty List** (3-column specialty-grouped cards with `* >` EPO markers)
   - **Specialty Abbreviations** (`code -> description` lookup table)
   - **Participating Physicians List by State** (fixed tabular coordinates with multi-location continuation rows, wrapped names, unnamed practice entries, and `*` Not Accepting New Patients / `†` Age Restricted / `»` Primary Location markers), stopping before the trailing alphabetical index.
3. **Multi-network Plan-Net normalization and Stage 2 NPI resolution**: Hospitals and specialty facilities emit `Location`, `Organization` (`fac`), and `OrganizationAffiliation` linked to `SIGNATURE_CARE_PPO` (and `SIGNATURE_CARE_EPO` when flagged `* >`). Clinician practice groups emit `prvgrp` organizations, and named clinicians resolve active Type 1 NPIs in read-only batches via `medical_directory_npi_resolution` before emitting `Practitioner` and `PractitionerRole` resources with NUCC + `urn:parkview-signature-care:specialty` codings and `newpatients` (`nopt` / `newpt`) extensions across both networks.
4. **Durable zero-fetch retries**: The raw PDF (`raw/directory.pdf`), SHA-256 receipt (`raw/raw_receipt.json`), sorted gzipped family NDJSON files (`normalized/*.ndjson.gz`), and completion manifest (`complete.json`) are committed atomically under `<artifact_root>/parkview-signature-care-directory/<capture_id>/`. Retries of the same `root_run_id` reuse verified `complete.json` or retained raw PDFs with zero origin HTTP requests.
