# Primary Health Partners provider directory

The `primary-health-partners-directory` source reads the public WordPress REST
collections (`wp-json/wp/v2/pages` and `wp-json/wp/v2/our-team`) of
`https://primary-healthpartners.com`. No account or proxy route is required;
requests use direct verified HTTPS and stop on access denial or malformed data.

## Purpose

Primary Health Partners is a Direct Primary Care clinic group, not an insurer.
The directory records where each clinician practices across the clinic locations
and models the clinic group as one Plan-Net `Organization` (`ntwk`) so its
clinicians can be filtered as a single searchable clinic network. It emits no
insurance plans.

## Completeness

Each acquisition fetches every page of both public WordPress collections, checks
that the item counts match `X-WP-Total`, and retains the raw JSON and resolved
clinician NPIs under SHA-256 envelopes (`wp_capture.json` and
`npi_resolution.json`) so same-root retries replay deterministically without
origin requests.

If an origin failure interrupts acquisition before `wp_capture.json` is written,
same-root retries remain refused with
`primary_health_partners_directory_retained_capture_required`; recover by
starting a new run with a fresh acquisition root.

The run fails before writing candidate rows when:

- the `/locations/` page is missing or any clinic card lacks a valid US street address;
- fewer than 8 clinics or fewer than 20 clinicians are published;
- any clinic page referenced from `/locations/` is missing or lists no clinicians;
- any clinician link points to an unknown `/our-team` entry, or more than 5% of
  `/our-team` entries are unassigned to a clinic;
- fewer than 90% of listed clinicians resolve to a unique NPI and usable clinic address.

## Clinician identity

The public WordPress pages publish no NPI. Every clinician is matched
deterministically to NPPES through the shared medical resolver using verified
clinic addresses, phones, ZIP codes, and state-unique legal/middle-name evidence.
A clinician with no match or conflicting matches is excluded.

## Resources

- Each clinic becomes an active `Location` and a practice `Organization` linked
  to the root `Primary Health Partners` `Organization` via `OrganizationAffiliation`.
- One Plan-Net `plannet-Network` `Organization` (`primary-health-partners-network`,
  type `ntwk`) represents the Direct Primary Care clinic network.
- Each matched clinician becomes a `Practitioner` keyed by NPI, with one
  `PractitionerRole` per clinic carrying the clinic phone, publisher specialty
  text under `urn:primary-health-partners:specialty`, and a Plan-Net
  `network-reference` extension pointing to `Organization/primary-health-partners-network`.
