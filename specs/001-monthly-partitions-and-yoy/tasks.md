# Tasks: Monthly partitions and a seasonally controlled policy estimate

## Phase 1: Setup
- [x] T001 Months, seasons and periods in `pipeline.py`; `download_data.py` lists the twelve months

## Phase 2: User Story 2 - Monthly partitions (P2, foundation for P1)
- [x] T002 `ingest_bronze_month` with predicate overwrite and `source_month`
- [x] T003 `build_silver_month` with the same-month rule, season and period columns
- [x] T004 Dagster: partitioned Bronze and Silver (download if missing), Gold over all partitions
- [x] T005 [P] Tests: incremental build equals full build; re-running a month changes nothing; history shows partition writes

## Phase 3: User Story 1 - Seasonal control (P1)
- [x] T006 Gold: existing tables limited to the policy season; `gold_season_comparison`; `gold_policy_effect`
- [x] T007 [P] Tests on hand-made trips with a known seasonal and policy effect
- [x] T008 Dashboard leads with the controlled estimate

## Phase 4: Polish
- [x] T009 Run on the real twelve months; record the numbers
- [x] T010 How-to-run check: month-by-month materialization, re-run idempotency, README numbers
- [x] T011 ADRs 0006 and 0007; README; export the Gold snapshot
