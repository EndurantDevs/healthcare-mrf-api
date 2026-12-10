# Vision Care Direct Provider Directory

The `vision-care-direct-directory` source imports the public Vision Care Direct
office and doctor search (`https://admin.vcdplans.com`) into Plan-Net `M5` FHIR
resources (`Location`, `Organization`, `OrganizationAffiliation`,
`Practitioner`, and `PractitionerRole`). The publisher offers no FHIR endpoint
or bulk file.

## Networks

- `vision-care-direct-network`: **Vision Care Direct**, every listed office
- `vision-care-direct-network-vcd-plus`: **VCD PLUS**, only offices the search
  marks as PLUS

## Acquisition

1. **List offices by city.** A search returns at most 500 rows and matches the
   start of the city name. The import asks for each letter, also with a space in
   front because some city names are published that way, and splits a full window
   by the next character. Every row of a full window must appear again in its
   split windows. An office with a mistyped ZIP code is kept without a ZIP code.
2. **Check the list by state.** A second set of searches, one per U.S. state and
   territory, must return the same office ids. A state answer that reaches the
   500-row limit must be contained in the list. If the two lists disagree, the
   listing starts over; after three attempts the run fails and publishes nothing.
3. **Read each office.** One request per office returns its services and doctors.
   Each answer is saved, so a retry continues with the offices still missing.
   An office the publisher removes during the run is dropped.

Requests go through the configured proxy pool, at most six per second and eight
at a time.

## Normalization

- The publisher's office and doctor ids are kept as identifiers. A doctor listed
  at several offices is one `Practitioner`.
- Stores often list their own name among the doctors. Only entries with a
  clinical degree (`O.D.`, `M.D.`, `D.O.`) become a `Practitioner`.
- The publisher gives no NPI. The shared vision NPI resolver looks for exactly
  one match per office. A doctor receives an NPI only when all offices with a
  match agree on it; otherwise the doctor keeps the publisher id only.
