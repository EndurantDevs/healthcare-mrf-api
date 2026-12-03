# United Concordia Commercial Dental Provider Directory

This importer acquires public commercial dental directory rosters from the United Concordia Find a Dentist JSON API (`https://api.hmhs.com/tp2fd2/v1/services`) and projects them into canonical Plan-Net `M5` resources (`Location`, `Organization`, `OrganizationAffiliation`, `Practitioner`, `PractitionerRole`).

## Covered Networks

All 35 published United Concordia networks enumerated by `common/networks?brand=UCD&state={state}` are included, including:

* **Core commercial PPO & fee-for-service:** `074` (`Advantage Plus`), `898` (`Advantage Plus 2.0`), `070` (`Concordia Advantage`), `094` (`Alliance`), `895` (`Elite Plus`), `893` (`Elite Prime`), `016` (`National Fee-For-Service`), `027` (`ParNet Advantage`), `877` (`Concordia BRILLIANCE`), `878` (`Concordia CAPTIVATE`), `887` (`Concordia ELEVATE`), `879` (`Concordia INSPIRE`).
* **DHMO & regional networks:** `017`/`049` (`DHMO Concordia Plus` General/Specialist), `057`/`060` (`Keystone DHMO` General/Specialist), `8982` (`California Triple Access POS`), `990` (`New Mexico UCD Preferred`), `068` (`Highmark West Virginia`), `045` (`PA Chip`), `091` (`Solstice NJ`).
* **Federal & Medicare Advantage:** `888` (`Federal Dental Program Network`), `842` (`National Medicare Advantage Dental`).
* **Employer & specialty networks:** `999`, `8955`, `9803`, `056`, `061`, `8957`, `880`, `9802`, `8956`, `897`, `881`, `8801`.

## Completeness, Pacing, and Retry Reuse

* Each jurisdiction's county list is fetched via `GET /counties/{state}` and cached in `capture.sqlite3`.
* Each `(networkKey, state, county)` slice is fetched in pages of `1000` rows (`first=1&last=1000`, advancing through `matchCount`) and verified to match `matchCount` exactly.
* Individual dentist rows emit `Practitioner`, `Location`, `PractitionerRole`, and practice `Organization`/`OrganizationAffiliation` records from `associations`. Group rows (`groupIndicator="Y"` or `npiType="2"`) emit practice `Organization` (with Type-2 NPI when present), `Location`, and `OrganizationAffiliation` without polluting `Practitioner`.
* All origin requests route through the verified shared Source HTTP proxy pool with adaptive AIMD concurrency and per-proxy deferral on `401`/`403`/`429`.
* Raw responses are retained compressed in `capture.sqlite3` under `acquisition_root_run_id` so stopped runs replay without repeating completed origin requests.
