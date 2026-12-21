# Ohio PPO Connect provider directory

The `ohio-ppo-connect-directory` source reads the complete paginated results of
the public provider search at `https://www.ohioppoconnect.com`. The search
needs no account. Requests use the source proxy route and stop on any access
denial or rate limit.

## Coverage

| Network id | Published network |
| --- | --- |
| 1 | Ohio PPO Connect |

The search form filters by `drpState=- ALL -` (which includes participating
providers in bordering states in addition to Ohio) and captures both the
physician (`drpProviderType=1`) and facility (`drpProviderType=2`) rosters
sorted alphabetically by name (`drpSort=2`).

## Completeness

The publisher's PDF export endpoint fails on this site, so the capture
paginates the public search results 30 cards per page using stateless POST
pagination (`currentOffset`, `currentTotal`, `next=Next`) with one request at a
time.

A capture is accepted only when:

- the search form keeps the expected network (`1` -> `Ohio PPO Connect`) and
  provider-type options;
- each page reports the exact expected `currentOffset`, `(start-end) of total`
  range, card count, and `Next` button presence;
- every page carries the same `Last Updated` date and total row count;
- the total cards captured across all pages equals the stated total.

A changed menu, total, or update date, a missing card, or an offset mismatch
stops the run before any candidate row is written. Pages are retained by
digest, so a retry of the same run resumes from its retained pages.

## Resources

Each published provider-address card produces one membership using the shared
normalization layout:

- A clinician becomes a `Practitioner` with one `PractitionerRole` per office
  address linked to the Ohio PPO Connect network `Organization`.
- A facility becomes an `Organization` (`fac`) with one
  `OrganizationAffiliation`. Practitioner rows marked `(FAC)` join the
  facility side.

The publisher prints no NPI. The shared medical resolver matches clinicians to
NPPES by name and office evidence. Clinicians without one clear match stay in
the directory without an NPI. Facilities carry no NPI.
