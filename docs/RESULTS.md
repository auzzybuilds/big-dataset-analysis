# Run results - NYC Yellow Taxi, Jan-Mar 2024

Measured on 2026-12-17 UTC, Linux (2 vCPU, 3.8 GB RAM), Python 3.12, PySpark 3.5.3, Java 17 (`jdk4py==17.0.9.2`), Spark `local[2]`, driver 1500 MB, 8 shuffle partitions. Source: NYC TLC Yellow Taxi Parquet Jan-Mar 2024 plus `taxi_zone_lookup.csv`. Hourly answers are in [HOURLY.md](HOURLY.md).

## Prepare (`spark_jobs.prepare`)

| Metric | Value |
|---|---|
| Raw files | `yellow_tripdata_2024-01.parquet` 2,964,624 rows (49,961,641 B); `-02` 3,007,526 rows (50,349,284 B); `-03` 3,582,628 rows (60,078,280 B); zone CSV 12,331 B |
| Raw rows | 9,554,778 |
| Clean rows | 8,463,166 (88.58%) |
| Dropped rows | 1,091,612 (11.42%), single combined count |
| `pickup_date` partitions | 91 |
| Clean + partitioned Parquet write | 35.89 s |

Clean rows per month: 2024-01 = 2,715,693; 2024-02 = 2,716,284; 2024-03 = 3,031,189.

## Analyze (`spark_jobs.analyze`)

Six queries took 10.48 s total after the cached scan: q1 2.82 s, q2 1.19 s, q3 2.09 s, q4 1.61 s, q5 1.64 s, q6 1.12 s. Cache build and first scan took about 25 s. The analyze job ran 11:58:17-11:58:58 UTC.

### Q1 - Monthly trips, revenue, tips, averages

| Month | Trips | Revenue | Tips | Avg fare | Avg mi | Avg min | Passengers |
|---|---:|---:|---:|---:|---:|---:|---:|
| 2024-01 | 2,715,693 | $73,257,662.56 | $9,338,480.39 | $18.06 | 3.23 | 14.87 | 3,635,644 |
| 2024-02 | 2,716,284 | $73,305,777.96 | $9,416,688.92 | $18.03 | 3.17 | 15.26 | 3,600,893 |
| 2024-03 | 3,031,189 | $84,556,173.24 | $10,792,060.15 | $18.76 | 3.33 | 16.02 | 4,052,419 |
| **Total / weighted** | **8,463,166** | **$231,119,613.76** | **$29,547,229.46** | **$18.30** | **3.25** | **15.41** | **11,288,956** |

### Q3 - Top 10 pickup zones

| Borough | Zone | Trips | Revenue | Avg total | Avg mi |
|---|---|---:|---:|---:|---:|
| Manhattan | Midtown Center | 420,942 | $10,230,660.61 | $24.30 | 2.34 |
| Manhattan | Upper East Side South | 413,313 | $8,292,220.48 | $20.06 | 1.74 |
| Queens | JFK Airport | 385,936 | $31,000,969.65 | $80.33 | 15.92 |
| Manhattan | Upper East Side North | 384,725 | $7,892,580.83 | $20.51 | 1.90 |
| Manhattan | Midtown East | 315,149 | $7,461,369.82 | $23.68 | 2.27 |
| Manhattan | Times Sq/Theatre District | 302,344 | $8,216,489.23 | $27.18 | 2.99 |
| Manhattan | Penn Station/Madison Sq West | 301,695 | $7,359,676.93 | $24.39 | 2.26 |
| Manhattan | Lincoln Square East | 292,275 | $6,258,445.29 | $21.41 | 2.11 |
| Queens | LaGuardia Airport | 271,482 | $17,895,246.44 | $65.92 | 9.53 |
| Manhattan | Midtown North | 256,430 | $6,126,786.73 | $23.89 | 2.38 |

JFK alone supplies 13.41% of all revenue in the three months.

### Q4 - Tips by payment type

| Payment | Trips | Share | Avg fare | Avg tip | Avg tip % | Total tips | Tipped % |
|---|---:|---:|---:|---:|---:|---:|---:|
| Credit card | 7,113,973 | 84.06% | $18.31 | $4.15 | 25.37% | $29,545,784.08 | 95.16% |
| Cash | 1,249,529 | 14.76% | $18.22 | $0.00 | 0.00% | $239.79 | 0.00% |
| Dispute | 69,335 | 0.82% | $19.53 | $0.01 | 0.10% | $1,018.42 | 0.10% |
| No charge | 30,329 | 0.36% | $17.40 | $0.01 | 0.03% | $187.17 | 0.08% |

TLC does not record cash tips, so cash tip figures are effectively zero.

### Q5 - Airport vs city pickups

| Airport | Trips | Share | Avg mi | Avg min | Avg fare | Avg total | Avg tip % | Avg speed |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| No | 7,805,696 | 92.23% | 2.40 | 13.74 | $15.33 | $23.34 | 21.66% | 10.09 mph |
| Yes | 657,470 | 7.77% | 13.29 | 35.25 | $53.55 | $74.38 | 17.38% | 24.15 mph |

Airport = pickup location ID 1 (Newark), 132 (JFK) or 138 (LaGuardia).

## Tests

`PYTHONPATH=. .venv/bin/python -m pytest -q` -> `17 passed in 15.24s` locally on 2026-12-17 UTC after the downloader integrity and month-selection changes; GitHub Actions runs the same command on every push. Tests cover: cleaning and all validity filters; edge cases (zero fare, unknown payment label, boundary duration/distance/passengers, 1 mph floor, slow trips excluded); missing-column error; all six query outputs; `prepare.py` writing and reading partitioned Parquet and its stats; missing-input errors; month validation and bounds; `prepare --months` filtering and partitioning; `find_inputs` month selection; downloader skip, force-overwrite, Content-Length truncation rejection, unreadable Parquet rejection and stale `.part` cleanup; dynamic report generation and period labels; the committed report matching regenerated output; and SVG preview rendering. The Spark fixture is a synthetic 10-row DataFrame (4 valid trips, 6 invalid rows: out-of-window pickup, reversed timestamps, zero distance, 180 mph speed, negative fare, zone 264) plus a 3-row zone lookup; the prepare and month-filter tests reuse it.

## Fresh-clone verification

`bash scripts/run_all.sh` was run from a fresh copy (no `.venv`, no `data/`) on 2026-12-17 UTC and exited 0: downloaded 160,389,205 bytes, prepare took 40.73 s for clean + Parquet write, six queries took 10.35 s after cache, report and preview rebuilt, and the then 11 tests passed. All six `q*.csv` outputs matched the original run byte for byte. An old `run_all.sh` bug was fixed: pytest had been called without `PYTHONPATH=.`, so collection failed. After the later downloader and month changes the suite has 17 tests; those 17 passed locally in 15.24 s, and the report and preview were regenerated from the committed result CSVs. The full 160 MB download was not repeated for that later test run.

## Not verified

- Only Jan-Mar 2024 was processed on full TLC data (one 9.55M-row window). `download_data.py --months` and `spark_jobs.prepare --months` now support other months, and a 2024-02 subset is tested on the synthetic Spark fixture, but no other real month was downloaded or run end to end.
- Local mode only; no cluster, cloud storage, orchestration, or streaming path.
- Not tested on Windows or macOS.
- Per-rule drop counts were not measured; only the combined dropped total is known.
