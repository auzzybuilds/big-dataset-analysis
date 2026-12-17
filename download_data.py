"""Download NYC TLC Yellow Taxi trip data and the taxi zone lookup table.

Raw files are written to ``data/raw`` (gitignored). Safe to rerun: existing
files with a non-zero size are skipped unless ``--force`` is passed.
"""

from __future__ import annotations

import argparse
import sys
import urllib.request
from pathlib import Path

TRIP_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
ZONES_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
DEFAULT_MONTHS = ["2024-01", "2024-02", "2024-03"]
CHUNK_SIZE = 1 << 20


def download(url: str, target: Path, force: bool = False) -> None:
    if target.exists() and target.stat().st_size > 0 and not force:
        print(f"skip   {target.name} ({target.stat().st_size:,} bytes already present)")
        return
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(target.suffix + ".part")
    print(f"get    {url} -> {target.name}", flush=True)
    with urllib.request.urlopen(url, timeout=120) as response, open(tmp, "wb") as out:
        while True:
            chunk = response.read(CHUNK_SIZE)
            if not chunk:
                break
            out.write(chunk)
    tmp.replace(target)
    print(f"saved  {target.name}: {target.stat().st_size:,} bytes", flush=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--months", nargs="+", default=DEFAULT_MONTHS, help="YYYY-MM values")
    parser.add_argument("--raw-dir", default="data/raw", help="output directory")
    parser.add_argument("--force", action="store_true", help="redownload existing files")
    args = parser.parse_args()

    raw_dir = Path(args.raw_dir)
    download(ZONES_URL, raw_dir / "taxi_zone_lookup.csv", args.force)
    total = 0
    for month in args.months:
        target = raw_dir / f"yellow_tripdata_{month}.parquet"
        download(TRIP_URL.format(month=month), target, args.force)
        total += target.stat().st_size
    print(f"done: {len(args.months)} trip files, {total:,} bytes")
    return 0


if __name__ == "__main__":
    sys.exit(main())
