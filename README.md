# Big Dataset Analysis - NYC Yellow Taxi (Q1 2024)

[![CI](https://github.com/auzzybuilds/big-dataset-analysis/actions/workflows/ci.yml/badge.svg)](https://github.com/auzzybuilds/big-dataset-analysis/actions/workflows/ci.yml)

PySpark batch job that cleans 9.55M NYC yellow taxi trips and answers six questions on monthly revenue, demand by hour, pickup zones, tips, airport trips and traffic speed.

![Taxi results preview](docs/report-preview.svg)

**Real result:** 9,554,778 raw rows -> 8,463,166 clean trips (88.58%) -> 91 `pickup_date` partitions; $231,119,613.76 total amount, $29,547,229.46 recorded tips, peak 611,170 trips at 18:00, JFK Airport $31.0M revenue (13.41% of total).

## Questions and results

| # | Question | Answer |
|---|---|---|
| 1 | Monthly trips and revenue | Jan 2,715,693 / $73.26M; Feb 2,716,284 / $73.31M; Mar 3,031,189 / $84.56M (+11.6% trips) |
| 2 | Demand by pickup hour | Peak 18:00 = 611,170 trips; quietest 04:00 = 39,977; highest avg total 05:00 = $37.54 |
| 3 | Top pickup zones | Midtown Center leads trips (420,942); JFK leads revenue ($31.00M, 385,936 trips, avg $80.33) |
| 4 | Tips by payment | Card 7,113,973 trips (84.06%), 95.16% tipped, avg tip 25.37% of fare; cash 14.76%, tips not recorded by TLC |
| 5 | Airport vs city | Airport (zones 1/132/138) 657,470 trips (7.77%): 13.29 mi, 35.25 min, $74.38, 24.15 mph; city 92.23%: 2.40 mi, 13.74 min, $23.34, 10.09 mph |
| 6 | Speed by pickup hour | Fastest 05:00 = 19.58 mph; slowest 17:00 = 9.58 mph |

Full tables and timings: [docs/RESULTS.md](docs/RESULTS.md), [docs/HOURLY.md](docs/HOURLY.md). Raw CSVs: `results/q*.csv`. Offline HTML report: `results/report.html`.

## Run from a fresh clone

Needs Python 3.10+ (tested 3.12), network access and about 3 GB of disk. Source: NYC TLC CloudFront Parquet (160,389,205 bytes for Jan-Mar 2024) plus the taxi zone lookup CSV. Raw and curated data are gitignored.

```bash
git clone https://github.com/auzzybuilds/big-dataset-analysis.git
cd big-dataset-analysis
bash scripts/run_all.sh
```

`run_all.sh` creates `.venv`, installs `requirements.txt`, downloads the data, runs `spark_jobs.prepare`, `spark_jobs.analyze`, `scripts/build_report.py`, `scripts/build_preview.py` and `pytest`. It takes about 2-3 minutes on 2 vCPU and was run end to end from a fresh copy on 2026-12-17 UTC with exit code 0. Individual commands are in `scripts/run_all.sh`.

Other months: download them, then let `prepare` pick up every `yellow_tripdata_*.parquet` in `data/raw` (or pass `--months`):

```bash
.venv/bin/python download_data.py --months 2024-01 2024-02
PYTHONPATH=. .venv/bin/python -m spark_jobs.prepare --months 2024-01 2024-02
PYTHONPATH=. .venv/bin/python -m spark_jobs.analyze
.venv/bin/python scripts/build_report.py
.venv/bin/python scripts/build_preview.py
PYTHONPATH=. .venv/bin/python -m pytest -q
```

This overwrites `results/*.csv`, `results/prepare_stats.json`, `results/report.html` and `docs/report-preview.svg`. Month bounds and report/preview period labels are derived from the selected months.

## Measured results and environment

Full run on 2026-12-17 UTC, Linux (2 vCPU, 3.8 GB RAM), PySpark 3.5.3, Java 17 via `jdk4py==17.0.9.2`, `local[2]`, driver 1500 MB, 8 shuffle partitions:

- Clean + partitioned Parquet write: 35.89 s; 1,091,612 rows dropped (11.42%, one combined count).
- Six queries after cache build: 10.48 s total (2.82, 1.19, 2.09, 1.61, 1.64, 1.12 s); cache + first scan about 25 s.

`requirements.txt` pins `pyspark==3.5.3`, `jdk4py==17.0.9.2` and `setuptools==84.2.1` because Spark 3.5 fails on JDK 25 and `toPandas()` needs `distutils` on Python 3.12. `Airport_fee` (capital A) is checked at read time.

`download_data.py` validates `YYYY-MM` months, streams to a `.part` file with retries, checks `Content-Length` against bytes written when the server sends it, rejects empty files, checks that Parquet files are readable and have at least one row, and removes `.part` files on failure. Existing files are skipped only if they pass the same checks; `--force` downloads again.

## Tests and CI

GitHub Actions runs `PYTHONPATH=. python -m pytest -q` on every push (badge above). Local run on 2026-12-17 UTC after the integrity and month changes: **17 passed in 15.24 s**.

`tests/test_pipeline.py` covers cleaning and all validity filters, edge cases (zero fare, unknown payment, boundary duration/distance/passengers, 1 mph floor), missing-column error, all six queries, `prepare.py` writing/reading partitioned Parquet and its stats, missing inputs, month validation and bounds, `prepare --months` filtering (only the selected month is kept and partitioned), `find_inputs` month selection, downloader skip/force/cleanup, Content-Length truncation rejection, unreadable Parquet rejection, stale `.part` cleanup, dynamic report generation and period labels, committed report freshness, and SVG preview rendering.

Limits: only Jan-Mar 2024 was processed on full TLC data (one window, 9.55M rows). Other months are supported in code and tested on the synthetic Spark fixture, but other real months were not downloaded or run. Only local Spark mode was run: no cluster, cloud storage, orchestration or streaming. Per-rule drop counts were not measured. Not tested on Windows or macOS.

## How it works

1. `download_data.py` validates `YYYY-MM` months, streams TLC Parquet and the zone CSV into `data/raw/` via `.part` files with retries, verifies size and Parquet readability, and skips existing valid files unless `--force` is passed.
2. `session.py` enables bundled Java 17 (`jdk4py`) and builds a UTC SparkSession with Snappy output.
3. `prepare.py` finds raw files (selected months or all `yellow_tripdata_*.parquet`), derives the inclusive/exclusive date window, caches raw trips, calls `clean_trips` (filters, derived fields, zone broadcast join), writes Parquet partitioned by `pickup_date`, reads it back, and writes `results/prepare_stats.json` with `months` and `monthly`.
4. `analyze.py` caches the curated data, runs the six functions in `queries.py`, and writes each CSV plus `results/summary.json`.
5. `scripts/build_report.py` renders `results/report.html` from the CSVs with all narrative numbers and the month range label computed from data; `scripts/build_preview.py` renders `docs/report-preview.svg` from the same results.

## License

MIT © 2026 Auzzy. See [LICENSE](LICENSE).
