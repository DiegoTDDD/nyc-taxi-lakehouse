# NYC Yellow Taxi — Medallion Lakehouse

[![Tests](https://github.com/DiegoTDDD/nyc-taxi-lakehouse/actions/workflows/tests.yml/badge.svg)](https://github.com/DiegoTDDD/nyc-taxi-lakehouse/actions/workflows/tests.yml)
[![How-to-run check](https://github.com/DiegoTDDD/nyc-taxi-lakehouse/actions/workflows/howto-check.yml/badge.svg)](https://github.com/DiegoTDDD/nyc-taxi-lakehouse/actions/workflows/howto-check.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**Problem.** In January 2025 New York City started charging a congestion fee for driving into Manhattan's central business district. Answering whether it changed taxi use means separating the fee from winter, combining a year and a half of trip files whose schema changes mid-way, removing the invalid records, and trusting the aggregates that come out.

**Solution.** A medallion lakehouse (Bronze → Silver → Gold) in Delta Lake over 42.1 million trips in two Oct-Mar seasons, transformed with DuckDB and orchestrated by Dagster as monthly partitions: a month can be added or redone without touching the others. Eleven data-quality checks stop bad data before it reaches the numbers. The estimate compares the fee season with the same months a year earlier, so winter is taken out. A Streamlit dashboard presents the result.

- **Live dashboard:** [nyc-taxi-lakehouse.streamlit.app](https://nyc-taxi-lakehouse.streamlit.app)
- **Design decisions:** [`docs/adr/`](docs/adr/README.md)

---

## The business question

In January 2025, NYC introduced a congestion fee for trips into the Manhattan central business district (visible in the data as a new `cbd_congestion_fee` column from 2025 onward). **Did it change how people use taxis in Manhattan?**

Comparing Oct-Dec 2024 with Jan-Mar 2025 is not enough: taxi use changes every winter. So the project also loads the same six months one year earlier, when there was no fee. What winter does in that season is subtracted from what happened in the fee season ([ADR 0007](docs/adr/0007-seasonal-control.md)).

**What the data shows (Manhattan pickups, change from Oct-Dec to Jan-Mar):**

| Metric | 2024-25, with the fee | 2023-24, no fee | Attributable to the fee |
|---|---|---|---|
| Trips per day | −8.75% | −8.39% | **−0.36 points** |
| Average fare | −10.07% | −7.82% | **−2.25 points** |
| Average trip duration | −15.20% | −11.60% | **−3.60 points** |
| Average distance | −4.30% | −4.28% | −0.02 points (none) |

The raw before/after shows Manhattan trips down 10.7% (8,606,669 → 7,682,916), but trips per day fell almost as much over the same months a year earlier. **Almost all of the drop in trips is winter.** The fee's own mark is on the trips that remained: they got about 3.6 points shorter in time and 2.25 points cheaper than winter alone explains, while distance did not change. That pattern fits less congestion (same distance, less time). The estimate assumes winter would have changed taxi use the same way in both years.

![Congestion pricing impact](docs/images/dashboard_congestion.png)

---

## Architecture

A medallion lakehouse in open **Delta Lake** format, orchestrated as a graph of assets in **Dagster**.

```
TLC Parquet files  ──▶  Bronze  ──▶  Silver  ──▶  Gold  ──▶  Streamlit dashboard
                       (raw,      (clean,       (business
                        faithful)  enriched)     aggregates)
```

- **Bronze** — raw TLC Parquet ingested faithfully, with ingestion metadata (`_ingested_at`, `_source_file`), partitioned by `source_month`. Handles **schema evolution**: the 2025 files add `cbd_congestion_fee`, merged into the table while earlier rows stay null. *42,139,882 rows in twelve months.*
- **Silver** — cleaned and validated (removed non-positive fares, zero/absurd distances, inverted timestamps, invalid passenger counts, and trips whose pickup is outside the file's month), enriched with borough and zone names from the TLC zone lookup, labelled with season and period, partitioned by month. *36,024,864 rows (14.5% removed as invalid).*
- **Gold** — small, business-ready aggregate tables: the policy estimate (`gold_policy_effect`) and its inputs (`gold_season_comparison`), and for the fee season, congestion impact, demand by hour, revenue by borough and top routes.

### Incremental by month

Bronze and Silver are Dagster assets partitioned by the twelve months. Materializing a month downloads its file if needed and replaces only that month's partition, in one Delta commit, with a predicate overwrite ([ADR 0006](docs/adr/0006-monthly-partitions.md)). Running a month again leaves the tables unchanged. Gold reads every month. Tests build the lakehouse month by month, in a shuffled order with a month redone, and all at once, and require the same Gold tables.

```bash
dagster asset materialize -f src/nyc_taxi_lakehouse/definitions.py --select "bronze_trips,silver_trips" --partition 2025-01
dagster asset materialize -f src/nyc_taxi_lakehouse/definitions.py --select gold_tables
```

### Orchestration & data quality (Dagster)

The pipeline is a graph of three assets with declared dependencies; Dagster resolves the execution order. All the logic lives in `pipeline.py`, and the assets call it ([ADR 0004](docs/adr/0004-one-pipeline-module.md)). Eleven **asset checks** measure every layer after it is written. The critical ones are **blocking**: if Silver contains a non-positive fare, an impossible duration, a null key, or loses more than 30% of Bronze, the run stops before Gold is built ([ADR 0002](docs/adr/0002-quality-as-blocking-asset-checks.md)).

| Layer | Checks |
|---|---|
| Bronze | not empty (blocking) · the 2025 schema change arrived |
| Silver | positive fares and totals · durations 1 min to 24 h · values within the cleaning rules · no null keys · reconciles with Bronze (all blocking) · zone lookup coverage |
| Gold | hourly trips add up to the fee season's Silver rows · both eras present · all four season halves present for the estimate |

![Dagster asset lineage: twelve monthly partitions, all eleven checks passing on the real data](docs/images/dagster_lineage.png)

---

## Selected results

**Demand by hour of day** — the daily curve before and after the fee, as a raw comparison (Oct-Dec 2024 against Jan-Mar 2025, winter not removed): the after curve is lower at every busy hour, which the controlled estimate above attributes mostly to winter.

![Demand by hour](docs/images/dashboard_demand.png)

**Revenue by pickup borough** — Manhattan dominates; the drop after the fee is again the raw comparison, winter included.

![Revenue by borough](docs/images/dashboard_revenue.png)

**Top routes** — short intra-Manhattan hops (Upper East Side, Midtown) lead by volume.

![Top routes](docs/images/dashboard_routes.png)

---

## Design decisions

| Decision | Why |
|---|---|
| [Delta Lake + DuckDB, not Spark](docs/adr/0001-delta-lake-and-duckdb.md) | 42 million rows fit one machine; Delta brings schema evolution and safe overwrites |
| [Blocking asset checks](docs/adr/0002-quality-as-blocking-asset-checks.md) | Bad Silver never reaches the published numbers |
| [Delta read through `deltalake`, not DuckDB's extension](docs/adr/0003-read-delta-without-the-duckdb-extension.md) | No runtime download, so the pipeline and its tests work offline |
| [One pipeline module](docs/adr/0004-one-pipeline-module.md) | Removed the second copy of the SQL that Dagster used to run |
| [Dashboard reads a Parquet export](docs/adr/0005-dashboard-reads-a-parquet-snapshot.md) | The free host cannot run the pipeline. A monthly check keeps the export in line with the real data |
| [Monthly partitions, predicate overwrites](docs/adr/0006-monthly-partitions.md) | A month is added or redone alone, in one commit, and redoing it changes nothing |
| [The same months a year earlier as the control](docs/adr/0007-seasonal-control.md) | Separates the fee from winter, which the raw before/after cannot |

---

## Limitations

- **Parallel trends.** The estimate assumes winter changes taxi use the same way every year. Anything else that changed between 2024 and 2025 (ride-hailing prices, weather, the economy) is not separated from the fee.
- **Yellow taxis only.** Ride-hailing and green taxis also absorb demand, and they are not included.
- **Single machine.** Comfortable at this size. Billions of rows would need Spark or a warehouse.
- **The public dashboard shows the last exported run,** not a live pipeline; the monthly check compares that export with a fresh run on the real data.

---

## Tech stack

| Layer | Tool |
|---|---|
| Storage format | Delta Lake (`deltalake` / delta-rs) |
| Query engine | DuckDB over Arrow datasets read by `deltalake` (Parquet for the deployed app) |
| Orchestration | Dagster (assets + asset checks) |
| Dashboard | Streamlit + Plotly |
| Language | Python |

---

## Running it locally

```bash
# 1. Create and activate a virtual environment
python -m venv .venv
source .venv/Scripts/activate        # Windows (Git Bash)
# .venv\Scripts\Activate.ps1         # Windows (PowerShell)
# source .venv/bin/activate          # macOS / Linux

# 2. Install dependencies
pip install -r requirements.txt

# 3. Download the raw data (~700 MB; optional: a month's run downloads its own file)
python src/nyc_taxi_lakehouse/download_data.py
python src/nyc_taxi_lakehouse/download_zones.py

# 4. Run the pipeline via Dagster
dagster dev -f src/nyc_taxi_lakehouse/definitions.py
# then open http://localhost:3000, materialize bronze_trips and silver_trips for every month
# (a backfill over all partitions), then gold_tables

# 5. Export the Gold tables to Parquet for the dashboard
python src/nyc_taxi_lakehouse/export_gold.py

# 6. Launch the dashboard
streamlit run dashboard.py

# Tests (no data download needed)
pip install -r requirements-test.txt
pytest
```

## Automated checks

- **Tests** (`tests.yml`) run on every push and pull request: `ruff` (type hints required in the pipeline, and no `print` there) and 12 tests. They run Bronze, Silver and Gold on hand-made trips across the 2024/2025 schema change (cleaning rules, zone join, congestion era, every Gold aggregate), check that month-by-month and all-at-once builds give the same Gold, that redoing a month replaces only its partition, and that the estimate recovers a known seasonal and policy effect. They materialize the Dagster graph partition by partition with all eleven checks; one test plants a negative fare and verifies that the blocking check stops the run before Gold is written.
- **How-to-run check** (`howto-check.yml`) runs the README steps on the real data every month: it downloads 700 MB, materializes the twelve months one Dagster run each and then Gold, fails if any of the eleven checks does not pass, runs one month again and requires the same row counts, verifies the counts and the estimate quoted above, and compares the exported Gold tables with the committed ones.
- **Windows check** (`windows-check.yml`) installs and smoke-tests the project on Windows.
- **Security audit** (`security-audit.yml`) audits every `requirements*.txt` with `pip-audit` whenever dependencies change and every Monday. It fails only when a vulnerable package has a fixed version available.
- **App health** (`app-health.yml`) opens the [live app](https://nyc-taxi-lakehouse.streamlit.app) in a real browser after each push and on an hourly schedule. GitHub runs that schedule irregularly, so the portfolio's [demos-awake](https://github.com/DiegoTDDD/diegotddd.github.io/blob/main/.github/workflows/demos-awake.yml) loop also opens it about every 5.5 hours (waking it if it was asleep, so a visitor never meets the sleep screen Streamlit shows after 12 hours without a visit) and fails if the app shows an error.

## Project layout

```
nyc-taxi-lakehouse/
├── src/nyc_taxi_lakehouse/
│   ├── pipeline.py        # Bronze ingestion, Silver rules + SQL, Gold queries, quality helpers
│   ├── definitions.py     # Dagster assets (monthly partitions), the Lakehouse resource and the eleven checks
│   ├── bronze.py / silver.py / gold.py   # the same steps without Dagster
│   ├── download_data.py   # the twelve TLC monthly files
│   ├── download_zones.py  # the taxi zone lookup
│   └── export_gold.py     # Gold -> data/gold_parquet/ for the dashboard
├── scripts/exploration/   # one-off scripts used while building the layers
├── tests/                 # pytest on hand-made lakehouses
├── specs/                 # Spec Kit: specification, plan and tasks per feature
├── dashboard.py           # Streamlit app (reads data/gold_parquet/)
├── data/gold_parquet/     # committed Gold export for the deployed dashboard
├── docs/adr/              # architecture decision records
├── pyproject.toml         # project metadata, pytest and ruff settings
├── requirements.txt       # pinned pipeline + dashboard dependencies
└── requirements-test.txt  # requirements.txt + pytest
```

## Data source

[NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) — Yellow Taxi, October 2023 through March 2024 and October 2024 through March 2025. Raw data is not versioned in this repository.
