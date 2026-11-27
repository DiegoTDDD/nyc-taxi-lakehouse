# Implementation Plan: Monthly partitions and a seasonally controlled policy estimate

**Branch**: `001-monthly-partitions-and-yoy` | **Date**: 2026-11-27 | **Spec**: [spec.md](spec.md)

## Summary

Extend the window to two Oct-Mar seasons (twelve TLC months), partition Bronze and Silver by
source month with predicate overwrites so each month is processed alone and idempotently, expose
the months as Dagster partitions, and add Gold tables that estimate the fee's effect as the
policy season's seasonal change minus the prior season's.

## Technical Context

**Language/Version**: Python 3.11

**Primary Dependencies**: Dagster 1.13 (StaticPartitionsDefinition), deltalake 1.6.6
(predicate overwrite, schema merge), DuckDB 2.0

**Storage**: Delta tables under `data/lakehouse/`, Bronze and Silver partitioned by `source_month`

**Testing**: pytest on hand-made trips in four months (two per season); how-to-run check on the
real twelve months

**Target Platform**: Linux, macOS, Windows; Streamlit Community Cloud for the dashboard

**Project Type**: batch data pipeline with an orchestrator

**Performance Goals**: one month (about 3.5 million trips) through Bronze and Silver within the
memory of a 7 GB machine

**Constraints**: no Spark; downloads about 700 MB for the full window

**Scale/Scope**: about 42 million raw trips

## Constitution Check

| Principle | How the plan meets it |
|---|---|
| I. One implementation | Month functions live in `pipeline.py`; Dagster assets pass the partition key. |
| II. Bad data never reaches the numbers | New rule counted with the others; blocking checks unchanged and run over the whole table. |
| III. Re-runnable | Predicate overwrite per month; tests prove incremental = full and re-runs change nothing. |
| IV. Claims follow the data | README numbers asserted by the how-to-run check on real data; parallel-trends assumption stated. |
| V. Offline-testable | Four hand-made months exercise partitions and the estimate. |

## Project Structure

```text
src/nyc_taxi_lakehouse/
├── pipeline.py        # MONTHS, season(), ingest_bronze_month, build_silver_month, Gold incl. policy effect
├── definitions.py     # partitioned bronze_trips / silver_trips, gold_tables, checks
├── download_data.py   # the twelve months; download_month() used by the Bronze asset
├── bronze.py / silver.py / gold.py
└── export_gold.py
tests/
├── conftest.py        # trips in four months across two seasons
├── test_pipeline.py
├── test_partitions.py # incremental = full, idempotent month, new rule
└── test_definitions.py
docs/adr/0006-monthly-partitions.md, 0007-seasonal-control.md
```
