# Rate-file provider networks

These sources have no public provider directory that names the network. Their
membership comes from the in-network rate files that each publisher must post
under the Transparency in Coverage rule. The
[provider roster import](provider-roster-directory.md) describes the commands.
The files are public, need no account, and change monthly.

| Source ID | Network | Published file |
| --- | --- | --- |
| `healthlink-roster-directory` | HealthLink HMO | the `healthlink-hm2-hl` file that most plans in the index share |
| | HealthLink PPO | the `healthlink-ppo-hl` file that most plans in the index share |
| | HealthLink Open Access III | both files above |
| `medcost-roster-directory` | MedCost PPO | `MedCost_Preferred_ffs_in-network` |
| `sentara-commercial-roster-directory` | Sentara Vantage (HMO, POS) | `Sentara-Health-Plans_HMO_in-network-rates` |
| | Sentara Plus (PPO) | `Sentara-Health-Plans_OHIC_in-network-rates` |
| `hmsa-roster-directory` | HMSA HMO | `in-network-file-hmo` |
| `magnacare-roster-directory` | MagnaCare PPO | `MagnaCarePPO_in-network` |

Start from the publisher's current monthly index where one exists, and use the
file that the index assigns to the plans of the network. Do not reuse last
month's file name.

## Rules for each publisher

- **HealthLink.** The index also lists variants of both files for single
  employers, and rate files of other networks that some plans add. Do not
  import them as HealthLink networks. Open Access III plans cite an HMO file and
  a PPO file together, so this network is the union of both.
- **Sentara.** Pass `--exclude-network-name "Not Available"`. The publisher puts
  this label on rate schedules that belong to no named network, and their
  providers are mostly outside its service area. The Vantage, HMO and POS plans
  cite the first file. The Plus and PPO plans cite the second one.
- **MagnaCare.** Some rates reference provider groups that the file does not
  define. Count them for each release, review them, and pass the number with
  `--undefined-groups`. Their providers are unknown and are not members.

## Coverage limits

A rate file proves that a provider has a negotiated rate in the network. It does
not give service locations, specialties, or an accepting-patients status. Each
membership is therefore an NPI and a network, without a `Location`. The registry
supplies only the entity type and the name. Compare each network's member count
with the previous release before you authorize a new one.
