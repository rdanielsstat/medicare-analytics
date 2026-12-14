"""
scripts/build_county_geojson.py: rebuild dashboards/geo/us_counties_<year>.geojson
from the Census Bureau's cartographic boundary file.

    make county-geojson              # 2024 boundaries
    make county-geojson YEAR=2025    # a newer release

Downloads cb_<year>_us_county_20m.zip (about 1 MB), converts it to GeoJSON
keyed by five-digit county FIPS code, and rounds coordinates to three decimals
(about 100 m), which keeps the file small and is plenty at dashboard zoom. It
then reports any county in the latest local CMS parquet that has no boundary.

Needs pyshp, which the make target adds for the run only.
"""
from __future__ import annotations

import argparse
import io
import json
import sys
import tempfile
import zipfile
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parent.parent
GEO_DIR = ROOT / "dashboards" / "geo"
MASTER_DIR = ROOT / "data" / "raw" / "enrollment"
URL = "https://www2.census.gov/geo/tiger/GENZ{year}/shp/cb_{year}_us_county_20m.zip"
DECIMALS = 3


def rounded(coords):
    if isinstance(coords[0], (int, float)):
        return [round(coords[0], DECIMALS), round(coords[1], DECIMALS)]
    return [rounded(c) for c in coords]


def download(year: int, dest: Path) -> Path:
    url = URL.format(year=year)
    resp = requests.get(url, timeout=120)
    resp.raise_for_status()
    with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
        for member in zf.namelist():
            # Only the plain files the shapefile needs, never a path outside dest
            if "/" not in member and Path(member).suffix in (".shp", ".shx", ".dbf", ".prj", ".cpg"):
                zf.extract(member, dest)
    shp = dest / f"cb_{year}_us_county_20m.shp"
    if not shp.exists():
        raise SystemExit(f"{url} did not contain {shp.name}")
    print(f"downloaded {url} ({len(resp.content) / 1e6:.1f} MB)")
    return shp


def convert(shp: Path) -> dict:
    import shapefile  # pyshp

    features = []
    for item in shapefile.Reader(str(shp)).iterShapeRecords():
        rec = item.record.as_dict()
        geom = item.shape.__geo_interface__
        features.append({
            "type": "Feature",
            "id": rec["GEOID"],
            "properties": {"name": rec["NAMELSAD"], "state": rec["STUSPS"]},
            "geometry": {"type": geom["type"], "coordinates": rounded(geom["coordinates"])},
        })
    return {"type": "FeatureCollection", "features": features}


def coverage(ids: set[str]) -> None:
    """Counties in the latest local CMS release with no boundary (the per-state
    'Unknown' rows, FIPS ending in 999, are left out of the mart anyway)."""
    files = sorted(MASTER_DIR.glob("*/medicare_monthly_enrollment_*.parquet"))
    if not files:
        print("no local CMS parquet in data/raw/enrollment; skipped the coverage check")
        return
    import pandas as pd

    df = pd.read_parquet(files[-1], columns=["YEAR", "MONTH", "BENE_GEO_LVL", "BENE_STATE_ABRVTN", "BENE_FIPS_CD"])
    months = ["January", "February", "March", "April", "May", "June", "July",
              "August", "September", "October", "November", "December"]
    county = df[(df["BENE_GEO_LVL"] == "County") & df["MONTH"].isin(months)]
    period = county["YEAR"].astype(int) * 100 + county["MONTH"].map(months.index)
    latest = county[period == period.max()]
    fips = set(latest["BENE_FIPS_CD"]) - {f for f in latest["BENE_FIPS_CD"] if f.endswith("999")}
    missing = sorted(fips - ids)
    print(f"coverage against {files[-1].name}: {len(fips) - len(missing)} of {len(fips)} counties have a boundary")
    if missing:
        by_state = latest[latest["BENE_FIPS_CD"].isin(missing)].groupby("BENE_STATE_ABRVTN")["BENE_FIPS_CD"]
        for state, codes in by_state:
            print(f"  no boundary: {state} {', '.join(sorted(codes))}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--year", type=int, default=2024, help="Census boundary release year (default 2024)")
    args = parser.parse_args()

    out = GEO_DIR / f"us_counties_{args.year}.geojson"
    with tempfile.TemporaryDirectory() as tmp:
        geo = convert(download(args.year, Path(tmp)))
    GEO_DIR.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(geo, separators=(",", ":")))
    print(f"wrote {out.relative_to(ROOT)}: {len(geo['features'])} counties, {out.stat().st_size / 1e6:.1f} MB")
    coverage({f["id"] for f in geo["features"]})
    if out.name != "us_counties_2024.geojson":
        print(f"the dashboard reads us_counties_2024.geojson: point COUNTY_GEOJSON in dashboards/app.py at {out.name}")


if __name__ == "__main__":
    sys.exit(main())
