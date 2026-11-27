# nyc-taxi-lakehouse Constitution

## Core Principles

### I. One implementation of the pipeline
All transformation logic lives in `pipeline.py`. Dagster assets, scripts and tests call it; no
second copy of the SQL exists anywhere (ADR 0004).

### II. Bad data never reaches the numbers
Every layer is measured after it is written. Checks that protect the published numbers are
blocking. A cleaning rule is a named condition, counted, never a silent filter.

### III. Re-runnable by design
Any unit of work (a month of trips) can be run again, alone or in any order, and gives the same
tables. Adding data processes only the new data.

### IV. Claims follow the data
A number in the README or dashboard comes from a run that CI repeats on the real files. A
conclusion names what it controls for and what it does not.

### V. Offline-testable
The pipeline and every check run in unit tests on hand-made rows with no download.

## Constraints
Single machine, free: Delta Lake through delta-rs, DuckDB, Dagster, Streamlit Community Cloud.
Python 3.11.

## Development Workflow
Spec Kit (constitution, specify, clarify, plan, tasks, implement), one folder per feature in
`specs/`. ruff and pytest gate every push; the how-to-run check repeats the README on real data.

## Governance
A principle changes only with an ADR that says why.

**Version**: 1.0.0 | **Ratified**: 2026-11-27 | **Last Amended**: 2026-11-27
