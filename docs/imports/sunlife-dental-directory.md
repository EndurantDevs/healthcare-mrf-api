# Sun Life Commercial Dental Provider Directory

This importer acquires public commercial dental directory rosters from the Sun Life Find a Dentist JSON endpoint (`https://member.sunlifeconnect.com/findadentist/rest/dentists/search`) and projects them into canonical Plan-Net `M5` resources (`Location`, `Organization`, `OrganizationAffiliation`, `Practitioner`, `PractitionerRole`).

## Covered Networks

* **Commercial PPO networks** (queried across all 56 U.S. jurisdictions):
  * `47` — `sunlife-network-ppo-47` (`Sun Life Dental Network`)
  * `46` — `sunlife-network-focus-46` (`Sun Life Focus Dental Network`)
  * `45` — `sunlife-network-assurant-45` (`Sun Life Assurant Dental Network`)
  * `44` — `sunlife-network-assurant-focus-44` (`Sun Life Assurant Focus Dental Network`)
* **Commercial DHMO / Prepaid networks** (queried per published `(planNumber, planState)` with empty `fromState` so cross-border offices are preserved):
  * `23` — `sunlife-network-dhmo-23` (`Sun Life Heritage Series`)
  * `24` — `sunlife-network-dhmo-24` (`Sun Life Legend Series`)
  * `25` — `sunlife-network-dhmo-25` (`Sun Life DentiCare`)
  * `26` — `sunlife-network-dhmo-26` (`Sun Life Georgia Prepaid`)
  * `27` — `sunlife-network-dhmo-27` (`Sun Life United Dental Care`)
  * `28` — `sunlife-network-dhmo-28` (`Sun Life CA UDC Prepaid`)
  * `29` — `sunlife-network-dhmo-29` (`Sun Life DHMO Dental Series`)

## Completeness, Pacing, and Retry Reuse

* Each query requests `searchType="byname"` with `maxLimit=100000` and verifies both `recordCount` (`"<returned> out of <total>"`) and the server's 100,000-row array cap (`SAFE_ROW_THRESHOLD = 95000`).
* Any capped slice is partitioned into exact specialty subsets (`00` General Dentist + `66` All Specialists, subdividing `66` into individual specialist codes `10, 15, 20, 30, 40, 50` if needed) and verified to match the parent total exactly.
* All origin requests route through the verified shared Source HTTP proxy pool with adaptive AIMD concurrency, bounded concurrent batch fetching, and per-proxy deferral on `401`/`403`/`429`.
* Raw responses are retained compressed in `capture.sqlite3` keyed by canonical request parameters under the run's `acquisition_root_run_id`. Retrying a stopped run replays retained responses without repeating completed origin requests; starting a new run uses a fresh root and fetches fresh data.
* Publisher holds (`401`/`403`/`429`) are recorded and honored without bypassing controls.
