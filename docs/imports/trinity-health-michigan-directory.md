# Trinity Health Michigan provider directory

The `trinity-health-michigan-directory` source reads the public provider pages of
`https://www.trinityhealthmichigan.org`. The pages need no account. Requests use
the source proxy route and stop on any access denial or rate limit.

## Purpose

This is a health system directory, not an insurer directory. It shows where a
clinician works and creates no insurance network. The pages list accepted
insurers by name. These names are not network membership and are not imported.

## Completeness

The capture reads the publisher's provider sitemap, then each listed page. It sends
one request at a time, at most one each second, so a full capture of about 6,000
pages takes about two hours. A page that the publisher cannot serve after four attempts
is counted and left out.

Each page is retained. A retry of the same run reads only the missing pages, and a
run with all pages sends no request.

The run stops before any candidate row is written when:

- the sitemap is cut off, uses another address form, or lists fewer than 3,000 providers;
- more than 5 pages, or 1% of the pages read, are removed, broken or not provider pages;
- fewer than 80% of the pages give both an NPI and an office;
- more than 3% of the listed offices have no complete street address.

## Resources

- A clinician becomes a `Practitioner` under the NPI printed on the page. Pages that
  share an NPI are one person.
- Each office becomes a `Location`. The clinician gets one `PractitionerRole` for each
  office, with the office phone when the page prints one. On a page with one office,
  the clinician's own phone is used if the office has none.
- A practice name becomes an `Organization` that is part of the health system, with one
  `OrganizationAffiliation` that names its locations.

Specialties keep the publisher's text and get no taxonomy code, because a nurse
practitioner can be listed under a physician specialty.

The source does not import:

- clinicians whose page prints no valid NPI and who have no clear match in NPPES by name and office;
- clinicians without an office, about 4% of the pages;
- post office boxes, because they are mailing addresses. A box printed below a street address
  is left out and the street address is kept.

The run proof counts each of these groups.
