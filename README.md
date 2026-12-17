# Big Dataset Analysis - NYC Yellow Taxi (Jan-Mar 2024)

PySpark batch pipeline over NYC TLC Yellow Taxi Parquet: **9,554,778 raw rows -> 8,463,166 clean trips -> 91 `pickup_date` partitions -> 6 questions**, exported as CSV and an offline HTML report.

![Results preview](docs/report-preview.svg)

## Architecture

```
TLC CloudFront Parquet 2024-01..03 (160.4 MB) + zone lookup
   | download_data.py (raw gitignored)
   v
data/raw -> spark_jobs/prepare.py (validate, filter, derive, join zones)
   v
data/curated/trips_by_date/pickup_date=YYYY-MM-DD/ (91 Snappy partitions)
   | spark_jobs/analyze.py (6 queries)
   v
results/q1_monthly.csv ... q6_speed_by_hour.csv + prepare_stats.json
   | scripts/build_report.py
   v
results/report.html (CSS bars + inline SVG, no JS/CDN)
```

## Dataset and run

Source: TLC CloudFront, 160,389,205 bytes of Parquet + 12,331-byte zone CSV; raw and curated data are not committed. Needs Python 3.10+ (tested 3.12, Linux, 2 vCPU, 3.8 GB RAM) and ~3 GB disk.

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python download_data.py
PYTHONPATH=. .venv/bin/python -m spark_jobs.prepare   # ~40 s
PYTHONPATH=. .venv/bin/python -m spark_jobs.analyze   # 10.5 s queries (+ ~25 s cache)
.venv/bin/python scripts/build_report.py
PYTHONPATH=. .venv/bin/pytest -q                      # 2 passed in 16.1 s
```

`bash scripts/run_all.sh` runs all steps. `requirements.txt` pins `jdk4py==17.0.9.2` (Java 17) and `setuptools`: Spark 3.5.3 fails on jdk4py's JDK 25 (`getSubject is not supported`), and `toPandas()` needs `distutils` on Python 3.12. Spark uses `local[2]`, 1500 MB driver, 8 shuffle partitions; `Airport_fee` (capital A) is checked at read time.

## Measured results (2026-12-17 UTC)

| Stage | Result |
|---|---|
| Raw -> clean rows | 9,554,778 -> 8,463,166 (88.58%); 1,091,612 dropped (11.42%, combined) |
| Parquet write | 91 `pickup_date` partitions, 35.89 s clean + write |
| Six queries after cache | 10.48 s total (2.82, 1.19, 2.09, 1.61, 1.64, 1.12 s) |
| Totals | $231,119,613.76 total; $29,547,229.46 tips; 11,288,956 passengers; avg fare $18.30, 3.25 mi, 15.41 min, $27.31/trip |

1. **Monthly:** Jan 2,715,693 trips/$73.26M; Feb 2,716,284/$73.31M; Mar 3,031,189/$84.56M (+11.6% trips).
2. **Hourly:** peak 18:00 (611,170 trips), low 04:00 (39,977); highest avg total 05:00 ($37.54).
3. **Zones:** Midtown Center leads trips (420,942); JFK leads revenue ($31.00M, 385,936 trips, avg $80.33, 13.41% of revenue); LaGuardia 271,482/$17.90M.
4. **Tips:** card 7,113,973 trips (84.06%), 95.16% tipped, avg $4.15 = 25.37% of fare; cash 1,249,529 (14.76%), ~$0 recorded (TLC omits cash tips).
5. **Airport vs city:** airport (zones 1/132/138) 657,470 trips (7.77%): 13.29 mi, 35.25 min, $74.38, 24.15 mph; city 7,805,696 (92.23%): 2.40 mi, 13.74 min, $23.34, 10.09 mph.
6. **Speed:** fastest 05:00 (19.58 mph); slowest 17:00 (9.58 mph), then 15:00 (9.59), 14:00 (9.81).

Details: [RESULTS.md](docs/RESULTS.md), [HOURLY.md](docs/HOURLY.md); charts: [report.html](results/report.html); CSVs in `results/`; `summary.json` is gitignored.

## Validation, tests, limits

Kept trips: pickup in Q1 2024 UTC; dropoff after pickup; 1-240 min; 0<distance<=200 mi; fare 0-1000; 0<total<=2000; passengers 0-8; location IDs 1-263; speed 1-80 mph. Derived: duration, distance, date/hour/month, day of week, speed, `tip_pct`, `is_airport`, `payment_label`, pickup borough/zone/service zone.

`PYTHONPATH=. .venv/bin/pytest -q` passes 2 tests in 16.1 s on a 10-row fixture (4 valid, 6 invalid) plus 3 zones: filtering, derived fields, zone join, all six queries.

Not verified: months after March 2024; cluster, cloud storage or orchestration; Windows/macOS; per-rule drop counts.

## Lessons and next steps

- Schema assertion at read time caught `Airport_fee`. Pin Java 17 and `setuptools` for Spark 3.5 on Python 3.12.
- On 3.8 GB RAM cached data spills to disk; fine for 8.5M rows, but a cluster plus Delta/Iceberg would scale better.
- Next: add months 04-12, per-rule data-quality counts, a scheduler, and a hosted dashboard.

## How it works

1. `download_data.py` streams TLC Parquet and zone CSV into `data/raw/` via `.part` files, skipping existing files.
2. `session.py` enables `jdk4py` Java (or `JAVA_HOME`) and builds a UTC, Snappy SparkSession.
3. `prepare.py` selects expected columns, caches and counts raw rows, then calls `clean_trips`.
4. `clean.py` filters invalid trips, derives fields, renames location IDs, and broadcast-joins pickup zones.
5. `prepare.py` writes Parquet by `pickup_date`, reads it back to verify counts and monthly totals, and saves `prepare_stats.json`.
6. `analyze.py` caches curated data, runs the six `queries.py` functions, and writes each CSV plus `summary.json`.
7. `scripts/build_report.py` renders the CSVs into offline `results/report.html`.
