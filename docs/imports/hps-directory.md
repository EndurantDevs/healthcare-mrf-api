# Health Payment Systems (HPS) Provider Directory

The `hps-directory` source imports all three open public networks published by
Health Payment Systems (`https://www.hps-findcare.com/pdx-api/`) into canonical
Plan-Net `M5` FHIR resources (`Location`, `Organization`,
`OrganizationAffiliation`, `Practitioner`, and `PractitionerRole`).

## Networks covered

- `hps-network-ppo` (`HPS-PPO`, upstream payer ID `[1]`): **HPS PPO**
- `hps-network-wps` (`HPS-WPS`, upstream payer IDs `[1, 3]`): **HPS Integrated with WPS**
- `hps-network-trilogy` (`HPS-TRILOGY`, upstream payer IDs `[1, 4]`): **HPS Integrated with Trilogy**
- Managing payer: `hps-payer` (**Health Payment Systems**)

## Acquisition and normalization flow

1. **Metadata discovery**: Validates `GET /pdx-api/networks`, loads all published
   specialties from `GET /provider-portal-api/master-data?type=SPECIALTY`, and
   enumerates all office types per atomic payer ID (`1`, `3`, `4`) via
   `POST /pdx-api/providers/office-type-search`.
2. **Window-safe concurrent capture**: Paginates `POST /pdx-api/providers/fetch`
   at the server-enforced 10-row page cap across every `(atomic_payer_id,
   specialty)` and `(atomic_payer_id, office_type)` slice while staying below the
   10,000-row result window (failing closed if any slice exceeds 10,000 rather
   than silently truncating results). Supports 50-egress proxy pool rotation
   with per-proxy cooldowns on HTTP 403/429, or verified direct HTTPS when
   proxying is disabled.
3. **Native NPI and multi-network M5 projection**: Preserves publisher-supplied
   Luhn-validated 10-digit `providerNpi` values directly on `Practitioner`
   resources, expands atomic payer memberships (`1`, `3`, `4`) onto all
   applicable HPS networks without duplicate fetching, emits `Location` and
   `Organization`/`OrganizationAffiliation` records for clinics and facilities,
   and persists durable SQLite checkpoints plus sorted gzipped `M5` NDJSON with
   SHA-256 verification so retries replay with zero upstream HTTP requests.
