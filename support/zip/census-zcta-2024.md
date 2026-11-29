# United States ZIP Code Tabulation Area (ZCTA) centroids and areas

The U.S. Census Bureau's 2024 National ZCTA Gazetteer file supplies the
`zcta5`, combined land and water area (`area_sqmi`), and interior point
coordinates (`lat`, `lon`) in `census-zcta-2024.tsv.gz` across all 33,791
ZCTAs in the 50 states, District of Columbia, Puerto Rico, and Guam.
[Census Bureau Gazetteer archive](https://www2.census.gov/geo/docs/maps-data/data/gazetteer/2024_Gazetteer/2024_Gaz_zcta_national.zip)

To reproduce the file from the downloaded archive, extract `GEOID`,
`ALAND_SQMI + AWATER_SQMI`, `INTPTLAT`, and `INTPTLONG` sorted by `zcta5`
and gzip the tab-separated output with a zero timestamp:

```sh
python3 - <<'PY'
import csv, gzip, io, zipfile
from pathlib import Path

with zipfile.ZipFile("2024_Gaz_zcta_national.zip") as archive:
    raw = archive.read(archive.namelist()[0]).decode("utf-8")

rows = []
for row in csv.DictReader(io.StringIO(raw), delimiter="\t"):
    cleaned = {key.strip(): value.strip() for key, value in row.items()}
    area = float(cleaned["ALAND_SQMI"]) + float(cleaned["AWATER_SQMI"])
    rows.append(
        (
            cleaned["GEOID"],
            f"{area:.3f}",
            f"{float(cleaned['INTPTLAT']):.6f}",
            f"{float(cleaned['INTPTLONG']):.6f}",
        )
    )
rows.sort(key=lambda item: item[0])
buf = io.StringIO()
writer = csv.writer(buf, delimiter="\t", lineterminator="\n")
writer.writerow(["zcta5", "area_sqmi", "lat", "lon"])
writer.writerows(rows)
Path("census-zcta-2024.tsv.gz").write_bytes(
    gzip.compress(buf.getvalue().encode("utf-8"), compresslevel=9, mtime=0)
)
PY
```
