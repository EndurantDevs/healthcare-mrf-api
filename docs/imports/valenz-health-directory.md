# Valenz Health provider directory

The `valenz-health-directory` source captures all active public networks from
the Valenz Health member portal provider locator API at
`https://pro-api.member.valenzhealth.com`. No account or API key is required.
Requests use the source proxy route and stop on any access denial or rate limit.

## Coverage

Active public networks are read from `GET /api/suggestions/networks` on each
run and emitted as separate `plannet-Network` `Organization` resources:

| Network id | Published network |
| --- | --- |
| 1 | Valenz Access Directory |
| 2 | Valenz Friendly |

Each US jurisdiction (50 states, DC, and territories) is queried via
`POST /api/providers/search` with `limit=25000` (falling back to `skip`/`limit`
pagination if any jurisdiction ever exceeds `25000` locations).

## Completeness

A capture is accepted only when:

- `GET /api/suggestions/networks` returns active public networks including the
  expected core network IDs (`1`, `2`);
- every jurisdiction response reconciles `locationsNumber` against parsed
  locations and matches `totalLength` and `totalProviders`;
- the sum of location totals across all jurisdictions equals the authoritative
  nationwide probe (`distance=25000`, `limit=1`);
- every returned location belongs to an active network returned by
  `/api/suggestions/networks`.

Any mismatch stops the run before candidate rows are written. Every JSON
document is retained under its SHA-256 digest so a retry replays retained
responses without repeating origin requests.

## Resources

- Physicians (`type = 2`) become `Practitioner` and `PractitionerRole`
  resources linked to each distinct network `Organization`.
- Facilities (`type = 1`) become `Organization` (`fac`) and
  `OrganizationAffiliation` resources linked to each distinct network
  `Organization`.
- The public API omits NPIs from JSON responses, so clinicians are matched
  deterministically against NPPES through the shared medical resolver using
  canonical office addresses, clinician names, and provider-ID sibling
  propagation. Unmatched clinicians remain in the directory under their
  publisher provider ID without an NPI.
