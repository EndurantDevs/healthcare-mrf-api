# Henry Ford Health provider directory

The `henry-ford-health-directory` source reads the public provider pages of
`https://www.henryford.com/physician-directory`. The pages need no account. Requests use
the source proxy route and stop on any access denial or rate limit.

## Purpose

This is a health system directory, not an insurer directory. It shows where a
clinician works and creates no insurance network.

## Completeness

The capture is the same as for the [Trinity Health Michigan directory](trinity-health-michigan-directory.md).
It reads the site's sitemap, then each listed provider page, at most one request each second, so a full
capture of about 9,600 pages takes three to four hours. Each page is retained, and a retry reads only the
missing pages.

The run stops before any candidate row is written when:

- the sitemap is cut off, uses another address form, or lists fewer than 5,000 providers;
- more than 5 pages, or 1% of the pages read, are removed, broken or not provider pages;
- fewer than 80% of the pages give both a matched NPI and an office;
- more than 3% of the listed offices have no complete street address.

## Clinician identity

The pages print no NPI. Every clinician is matched to NPPES by name and office, with the printed sex as a
tiebreak, by the same resolver that other medical directories use. A clinician with no match, or with two
different matches, is left out. The match is made once per acquisition and replayed on a retry.

## Resources

- A matched clinician becomes a `Practitioner` under the NPI from NPPES.
- Each office becomes a `Location`. The clinician gets one `PractitionerRole` for each
  office, with the office phone when the page prints one.
- An office name becomes an `Organization` that is part of the health system, with one
  `OrganizationAffiliation` that names its locations.

Specialties keep the publisher's text and get no taxonomy code.

The source does not import clinicians without an office, virtual offices, or post office boxes. The run
proof counts each of these groups and the number of matches by kind of evidence.
