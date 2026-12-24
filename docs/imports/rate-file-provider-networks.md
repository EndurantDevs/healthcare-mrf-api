# Rate-file provider networks

These rosters use the in-network rate files that each publisher must post
under the Transparency in Coverage rule. The
[provider roster import](provider-roster-directory.md) describes the commands.
The files are public, need no account, and change monthly.

| Source ID | Network | Published file |
| --- | --- | --- |
| `curative-roster-directory` | Curative Network | all six numbered `curative_in-network-rates` files |
| `healthlink-roster-directory` | HealthLink HMO | the `healthlink-hm2-hl` file that most plans in the index share |
| | HealthLink PPO | the `healthlink-ppo-hl` file that most plans in the index share |
| | HealthLink Open Access III | both files above |
| `medcost-roster-directory` | MedCost PPO | `MedCost_Preferred_ffs_in-network` |
| `health-new-england-roster-directory` | Nine Health New England commercial networks | `MA`, `HS` and `CONNECTORCARE` files ending in `_HEALTH-NEW-ENGLAND.json.gz` |
| `sentara-commercial-roster-directory` | Sentara Vantage (HMO, POS) | `Sentara-Health-Plans_HMO_in-network-rates` |
| | Sentara Plus (PPO) | `Sentara-Health-Plans_OHIC_in-network-rates` |
| `hmsa-roster-directory` | HMSA HMO | `in-network-file-hmo` |
| `magnacare-roster-directory` | MagnaCare PPO | `MagnaCarePPO_in-network` |
| `bcbs-il-roster-directory` | BCBS IL Blue Advantage HMO | `Blue-Cross-and-Blue-Shield-of-Illinois_Blue-Advantage-HMO_in-network-rates` |
| `uhc-commercial-roster-directory` | UHC Heritage Plus | `UnitedHealthcare-Plan-of-the-River-Valley--Inc-_Insurer_PS1-77_EL_in-network-rates` |
| | UHC NHP HMO | `Neighborhood-Health-Partnership--Inc_Insurer_HM1-41_V1_in-network-rates` and `OPH-195_in-network-rates` |
| `mass-general-brigham-roster-directory` | Complete HMO / Choice Easy Tier HMO | `INN_COMMERCIAL_HMO` |
| | Complete PPO Plus / Choice Easy Tier PPO Plus | `INN_COMMERCIAL_PPO` |
| | Allies HMO / Allies Choice HMO | `INN_ALLIES_HMO` |
| | Value HMO | `INN_VALUE_HMO` |
| `healthsmart-roster-directory` | HealthSmart Preferred | `HealthSmart-Preferred-Care-II-LP_HealthSmart-Preferred-SmartNET_in-network-rates` |
| | HealthSmart Physician/Ancillary Only | `HealthSmart-Preferred-Care-II-LP_HealthSmart-Physician-Ancillary-Only_in-network-rates` |
| | HealthSmart Accel | `HealthSmart-Preferred-Care-II-LP_HealthSmart-Accel-SmartNET_in-network-rates` |
| `multiplan-healtheos-roster-directory` | MultiPlan HealthEOS | `MPI_HEOS_innetworkrates_PRAC` and `MPI_HEOS_innetworkrates_FAC` |

Start from the publisher's current monthly index where one exists, and use the
file that the index assigns to the plans of the network. Do not reuse last
month's file name.

## Rules for each publisher

- **Curative.** Use the [publisher index](https://static.curative.com/transparency_in_coverage/table-of-contents.json)
  and the `curative-roster-directory` recipe in `process.tic_roster_refresh`.
  Verify the index still names six parts. Pass the file publication date as
  `snapshot_date` to `stage_tic_roster_release`. Each part must carry the same
  release date and contribute members under the exact label `Curative Network`.
  Eligible rates have a positive negotiated amount and expire on or after the
  UTC evaluation date. This is a shared provider network. Do not infer a
  narrower plan, supplemental network, benefit tier, or participating office.
- **HealthLink.** The index also lists variants of both files for single
  employers, and rate files of other networks that some plans add. Do not
  import them as HealthLink networks. Open Access III plans cite an HMO file and
  a PPO file together, so this network is the union of both.
- **Health New England.** Use the three `inNetworkRates` files from one
  effective [publisher release](https://mrf.healthsparq.com/hne-egress.nophi.kyruushsq.com/prd/mrf/HNE_I/HNE/latest_metadata.json).
  An index can announce next month's files early. Skip future dates and
  check the directory path because allowed-amount files share these filenames.
  Each file spans multiple networks. For each exact `network_name` on a
  provider reference, combine NPIs across all three files only when a positive
  unexpired rate references the group. The annotated Baystate HMO description
  duplicates a label on the same references and creates no separate network.
  Keep the [extended PPO networks](https://healthnewengland.org/provider-search)
  separate. The rate files do not establish which offices accept each plan.
- **Sentara.** Pass `--exclude-network-name "Not Available"`. The publisher puts
  this label on rate schedules that belong to no named network, and their
  providers are mostly outside its service area. The Vantage, HMO and POS plans
  cite the first file. The Plus and PPO plans cite the second one.
- **MagnaCare.** Some rates reference provider groups that the file does not
  define. Count them for each release, review them, and pass the number with
  `--undefined-groups`. Their providers are unknown and are not members.
- **BCBS IL.** Use the base `Blue-Advantage-HMO_in-network-rates.json.gz` file
  from the current monthly BCBS IL index, not the employer-specific variants.
- **UHC commercial.** UHC Heritage Plus uses the River Valley `PS1-77_EL`
  in-network file. UHC NHP HMO combines the Neighborhood Health Partnership
  `HM1-41_V1` medical file and `OPH-195` Optum Physical Health file via
  repeated `--members`.
- **Mass General Brigham Health Plan.** Use the four dated medical files
  under `INN/AWHP/` in the [publisher index](https://massgeneralbrighamhealthplan.org/pricetransparency/MRF/Base).
  Keep the full label on each provider reference together. The publisher
  shares three rosters across pairs of products and repeats a year-specific
  Choice Easy Tier label. The fourth roster covers Value HMO. Require a
  positive price still in effect on the review date. The two Complete files
  also serve individual plans. These files do not establish plan IDs, hospital
  tiers, or offices. Exclude separate employer, Select HMO, and vendor files,
  including the [supplemental networks](https://massgeneralbrighamhealthplan.org/providers/product-reference).
- **HealthSmart.** Use the `HealthSmart-Preferred-SmartNET`,
  `HealthSmart-Physician-Ancillary-Only`, and `HealthSmart-Accel-SmartNET`
  in-network archives from the current HealthSmart index for HealthSmart
  Preferred, HealthSmart Physician/Ancillary Only, and HealthSmart Accel.
- **MultiPlan HealthEOS.** The published `MultiPlan_HealthEOS` zip archive
  contains separate practitioner (`PRAC`) and facility (`FAC`) JSON members;
  extract each member to gzip, run `process.tic_network_roster` on both, and
  combine them via repeated `--members`.

## Coverage limits

A rate file proves that a provider has a negotiated rate in the network. It does
not give service locations, specialties, or an accepting-patients status. Each
membership is therefore an NPI and a network, without a `Location`. The registry
supplies only the entity type and the name. Compare each network's member count
with the previous release before you authorize a new one.
