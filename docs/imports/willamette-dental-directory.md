# Willamette Dental Provider Directory

This importer acquires the public Willamette Dental clinic and clinician directory
published at `https://locations.willamettedental.com` and normalizes it into the
`M5` FHIR Plan-Net resource surface (`Location`, `Organization`,
`OrganizationAffiliation`, `Practitioner`, `PractitionerRole`).

No account, registration, API key, or egress proxy is required. Requests run
directly over verified HTTPS strictly allow-listed to
`locations.willamettedental.com`.

## Acquisition and Completeness

1. **Office inventory** — fetches `https://locations.willamettedental.com/` and
   parses the embedded `APPVars.app_offices` GeoJSON `FeatureCollection` covering
   all active clinics across Oregon, Washington, and Idaho, including street
   address, city, state, postal code, phone number, office URL, and coordinates.
2. **Sitemap cross-check** — fetches `app_office-sitemap.xml` and
   `app_provider-sitemap.xml` and records their counts in the capture proof.
3. **Clinic rosters** — fetches each office page with bounded concurrency to
   extract `LocalBusiness` opening hours and `<section id="office-providers">`
   clinician cards (name, specialty, profile URL, languages, and published
   10-digit `data-id` NPI when present).
4. **Provider profiles** — fetches each unique provider profile page to capture
   explicit Oregon Health Plan (Medicaid) acceptance, new-patient status,
   spoken languages, and NPI fallback.
5. **Retained snapshot reuse** — writes `raw_snapshot.json.gz`, `raw_receipt.json`,
   sorted gzipped `M5` NDJSON families, and `complete.json` atomically so retries
   for the same `root_run_id` execute with zero origin requests.
6. **Read-only dental NPI resolution** — validates published Type 1 NPIs and
   deterministically resolves any clinicians missing a published `data-id` via
   `process.ameritas_directory_npi_resolution` against read-only reference tables.

## Network and Resource Semantics

- **`Organization/willamette-dental-group-network`** (`Willamette Dental Group`):
  the primary exclusive dental network across all Willamette Dental offices and
  clinicians in Oregon, Washington, and Idaho.
- **`Organization/willamette-dental-ohp-network`** (`Willamette Dental Oregon Health Plan`):
  emitted for clinicians and affiliated offices explicitly marked as accepting
  Oregon Health Plan on their provider profile pages, with `newpatients`
  (`newpt` / `nopt`) extensions reflecting open/closed OHP patient status.
- **`Location` & Clinic `Organization` / `OrganizationAffiliation`**: one
  clinic organization, active location (with coordinates and opening hours), and
  network affiliation per Willamette Dental office.
- **`Practitioner` & `PractitionerRole`**: clinicians deduplicated by validated
  Type 1 NPI (with deterministic name/specialty fallback when unresolved),
  mapped to standard NUCC dental taxonomy codes and linked to their practice
  offices and networks.
