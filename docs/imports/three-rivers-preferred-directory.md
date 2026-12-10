# Three Rivers Preferred provider directory

The `three-rivers-preferred-directory` source imports the public provider finder
of the Three Rivers Preferred PPO, a regional network for self-funded employers
in Northern Indiana operated by MedPartners. It is unrelated to the national
Three Rivers Provider Network (TRPN).

The finder serves HTML without an account. Acquisition uses the source proxy
routes at one paced rate for the whole origin.

## Scope

The publisher holds some contracts with a provider group as a whole and lists
only the group, without its clinicians. The import keeps that distinction:

- A row with a clinician becomes a `Practitioner` and a `PractitionerRole` at the
  listed location, in the Three Rivers Preferred network.
- A row without a clinician becomes an `OrganizationAffiliation` between the
  group and the network at the listed location. No clinician is inferred for it.

A clinician missing from this source can therefore still participate through a
group contract. The source row records this scope as
`first_party_directory_with_group_level_contracts`, and the capture proof keeps
the publisher's notice together with the number of group-level organizations.

The finder publishes no NPI. The shared medical resolver matches clinicians by
name against the office address, premise, phone and ZIP code. Clinicians without
a safe match are imported without an NPI. Tax IDs are kept on organizations,
except where the group name contains a listed clinician's surname, because such
an ID can belong to a person.

## Completeness

One capture reads the network twice, once unfiltered and once by city. It fails
unless every listing returns its declared number of rows, both sweeps hold the
same rows for every city that the search form offers, and the publisher's release
date stays unchanged. Rows in any other city appear only in the unfiltered sweep.
They are imported and counted separately.

A retry of the same acquisition replays the retained rows and identity matches
without new requests to the publisher. A run that stops before its capture is
complete needs a new acquisition.
