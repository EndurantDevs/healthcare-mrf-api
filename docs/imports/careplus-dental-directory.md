# CarePlus Dental provider directory

The `careplus-dental-directory` source acquires the Wisconsin Dental Associates
network for the CarePlus Diamond, Platinum and Preferred individual plans.

CarePlus establishes the individual plan scope, the exclusive Dental Associates
provider network, and the 14 participating Wisconsin clinic locations (where
CarePlus policy permits members to see any dentist at those 14 Dental Associates
clinics). Dental Associates' linked clinic rosters (`Meet Our Dentists`) supply
the current clinician-to-clinic assignments so departed clinicians on lagging
carrier clinic pages are not published.

Qualification checks all 14 clinics against both sites, retains the complete
payer-only and practice-only diff in the capture proof, and enforces regression
tripwires requiring at least one shared clinician per clinic, at least 75%
global overlap of payer-listed clinician-clinic pairs, and consistent clinician
names across clinics.

Clinician identities are resolved against active individual dental NPIs using
office-anchored address evidence. Ambiguous matches, conflicting NPIs across
clinics, and duplicate NPIs across profiles fail closed. Unmatched profiles and
non-office-only matches emit deterministic profile-slug `Practitioner` and
`PractitionerRole` resources without an `us-npi` identifier, subject to an 80%
minimum verified-NPI coverage floor across both unique profiles and clinic roles.

The source covers a single network shared by the three individual plans.
Employer Total Access and its separate tiers require their own source evidence.
