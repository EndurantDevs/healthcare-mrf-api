# CarePlus Dental provider directory

The `careplus-dental-directory` source acquires the Wisconsin Dental Associates
network for the CarePlus Diamond, Platinum and Preferred individual plans.

Acquisition checks all 14 clinics against both the insurer and the dental
practice. It retains conflicting clinician–clinic links for qualification and
requires every clinician to resolve to a verified dental NPI using office
evidence. The candidate writer starts only after the two rosters agree and all
identities qualify.

The source covers a single network shared by the three individual plans.
Employer Total Access and its separate tiers require their own source evidence.
