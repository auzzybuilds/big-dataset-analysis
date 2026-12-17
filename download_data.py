"""Download NYC TLC Yellow Taxi trip data and the taxi zone lookup table.

Raw files are written to ``data/raw`` (gitignored). Safe to rerun: existing
files are skipped only when they pass the same integrity checks as new
downloads (non-empty, and readable Parquet with at least one row). Use
``--force`` to download again. Incomplete downloads go to a ``.part`` file
and are removed on failure.
"""

from __future__ import annotations

import argparse
import sys
import time
import urllib.request
from pathlib import Path

import pyarrow.parquet as pq

from spark_jobs.months import parse_months

TRIP_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
ZONES_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
DEFAULT_MONTHS = ["2024-01", "2024-02", "2024-03"]
CHUNK_SIZE = 1 << 20


def validate_file(path: Path, suffix: str | None = None) -> None:
    """Raise OSError if a file is empty or an unreadable Parquet with no rows."""
    size = path.stat().st_size if path.exists() else 0
    if size <= 0:
        raise OSError(f"downloaded file is empty: {path.name}")
    kind = suffix if suffix is not None else path.suffix
    if kind == ".parquet":
        try:
            metadata = pq.ParquetFile(path).metadata
        except Exception as exc:  # pyarrow raises several error types
            raise OSError(f"downloaded Parquet is unreadable: {path.name}: {exc}") from exc
        if metadata is None or metadata.num_rows <= 0:
            raise OSError(f"downloaded Parquet has no rows: {path.name}")


def download(url: str, target: Path, force: bool = False, retries: int = 3) -> None:
    """Stream URL to target via a .part file, verify it, and retry failures."""
    if target.exists() and not force:
        try:
            validate_file(target)
            print(f"skip   {target.name} ({target.stat().st_size:,} bytes already present)")
            return
        except OSError as exc:
            print(f"redownload {target.name}: {exc}", flush=True)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(target.suffix + ".part")
    tmp.unlink(missing_ok=True)
    print(f"get    {url} -> {target.name}", flush=True)
    last_error: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            with urllib.request.urlopen(url, timeout=120) as response, open(tmp, "wb") as out:
                headers = getattr(response, "headers", None)
                expected_raw = headers.get("Content-Length") if headers is not None else None
                expected: int | None = None
                if expected_raw not in (None, ""):
                    try:
                        expected = int(expected_raw)
                    except (TypeError, ValueError):
                        expected = None
                written = 0
                while True:
                    chunk = response.read(CHUNK_SIZE)
                    if not chunk:
                        break
                    out.write(chunk)
                    written += len(chunk)
            if expected is not None and written != expected:
                raise OSError(
                    f"incomplete download for {target.name}: got {written} of {expected} bytes"
                )
            validate_file(tmp, target.suffix)
            tmp.replace(target)
            print(f"saved  {target.name}: {target.stat().st_size:,} bytes", flush=True)
            return
        except Exception as exc:  # network, HTTP, filesystem, or integrity error
            last_error = exc
            tmp.unlink(missing_ok=True)
            if attempt < retries:
                time.sleep(attempt)
    raise RuntimeError(f"download failed after {retries} attempts: {url}: {last_error}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--months", nargs="+", default=DEFAULT_MONTHS, help="YYYY-MM values")
    parser.add_argument("--raw-dir", default="data/raw", help="output directory")
    parser.add_argument("--force", action="store_true", help="redownload existing files")
    args = parser.parse_args()
    try:
        months = parse_months(args.months)
    except ValueError as exc:
        parser.error(str(exc))

    raw_dir = Path(args.raw_dir)
    download(ZONES_URL, raw_dir / "taxi_zone_lookup.csv", args.force)
    total = 0
    for month in months:
        target = raw_dir / f"yellow_tripdata_{month}.parquet"
        download(TRIP_URL.format(month=month), target, args.force)
        total += target.stat().st_size
    print(f"done: {len(months)} trip files, {total:,} bytes")
    return 0


if __name__ == "__main__":
    sys.exit(main())
