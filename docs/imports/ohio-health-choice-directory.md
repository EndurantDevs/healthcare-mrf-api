# Ohio Health Choice provider directory

The `ohio-health-choice-directory` source reads the complete printed rosters of
the public provider search at `https://www.ohiohealthchoice.com`. The search
needs no account. Requests use the source proxy route and stop on any access
denial or rate limit.

## Coverage

| Network id | Published network |
| --- | --- |
| 1 | Preferred Health Choice / Preferred Health Choice Plus |
| 42 | Ohio Health Choice for SummaCare Members |
| 80 | Summa Health 100 |
| 29 | NWOHP Choice |

The source does not cover:

- the NOMS search page, because it repeats network 1 under another label;
- the NWOHP network (id 58), because the publisher's export returns no rows;
- UH Choice and Ohio PPO Connect, because other sites publish them.

The authorized roster slot `ohio-health-choice-roster-directory` is separate and
stays empty until a licensed roster file exists.

## Completeness

For each network the capture reads the practitioner total and the facility total
from the search page, then downloads the matching exports. The publisher stops an
export after about 30 seconds, so a practitioner roster above 50,000 rows is
split by the specialty menu of the same search form.

The capture sends one request at a time, because simultaneous exports slow each
other past that limit. A full capture takes about 45 minutes.

A capture is accepted only when:

- each export holds exactly the number of rows it states, numbered in sequence;
- each export names the requested network;
- all exports with rows print the same update date;
- the exports of a roster add up to the total on the search page.

A changed menu or date, a missing row or an overlap stops the run before any candidate
row is written. Documents are retained by digest, so a retry of the same run
continues from them. If the publisher changes its data during a capture, start a
new run.

## Resources

Each published provider-address row gives one membership:

- A clinician becomes a `Practitioner` with one `PractitionerRole` for each
  address. The role names every network that lists the clinician there.
- A facility becomes an `Organization` with one `OrganizationAffiliation`. The
  practitioner exports repeat some facilities with the mark `(FAC)`. These rows
  join the facility.

The publisher prints no NPI. The shared medical resolver matches a clinician by
name and office evidence. A clinician without one clear match stays in the
directory without an NPI. Facilities carry no NPI.

The marks `PREFERRED PROVIDER` and `NETWORK WIDE` are not imported, because the
publisher does not describe them as network membership.
