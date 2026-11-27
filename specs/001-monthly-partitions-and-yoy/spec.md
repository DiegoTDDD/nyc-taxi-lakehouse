# Feature Specification: Monthly partitions and a seasonally controlled policy estimate

**Feature Branch**: `001-monthly-partitions-and-yoy`

**Created**: 2026-11-27

**Status**: Implemented

**Input**: User description: "Bring the lakehouse to senior level: process data incrementally
instead of rebuilding everything, and fix the analysis whose before/after comparison mixes the
policy with the change of season."

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Answer the policy question without the seasonal confound (Priority: P1)

An analyst wants to know what the congestion fee did to Manhattan taxi trips. Comparing
Oct-Dec 2024 with Jan-Mar 2025 mixes the fee with winter. The same two periods one year earlier,
when there was no fee, show what the season alone does. The difference between the two changes
is the estimate.

**Why this priority**: The headline number is the project's answer; it must not be confounded.

**Independent Test**: On hand-made trips where the season lowers trips by 10% in both years and
the fee by a further 5% in the policy year, the estimate is the 5%.

**Acceptance Scenarios**:

1. **Given** Silver holds both seasons, **When** Gold is built, **Then** `gold_policy_effect`
   lists, per metric, the Jan-Mar vs Oct-Dec change in the policy season, the same change one
   year earlier, and their difference in percentage points.
2. **Given** months differ in length, **When** trips are compared, **Then** trips are compared
   per day, not in total.
3. **Given** the dashboard, **When** it opens, **Then** it leads with the controlled estimate
   and keeps the raw before/after as context.

---

### User Story 2 - Add or redo one month without rebuilding the rest (Priority: P2)

The data engineer adds a month of TLC data, or reprocesses one month after fixing it. Only that
month is downloaded, written to Bronze and cleaned into Silver; Gold, which is small, is rebuilt.

**Why this priority**: Rebuilding 42 million rows to add 3 million is what breaks at scale.

**Independent Test**: Materialize months one at a time and all at once into two lakehouses;
every Gold table is identical. Materialize one month twice; the row counts do not change and
the Delta history shows only that month's partition replaced.

**Acceptance Scenarios**:

1. **Given** Bronze and Silver are partitioned by source month, **When** one month is
   materialized, **Then** only that partition is written (a predicate overwrite).
2. **Given** a month already loaded, **When** it is materialized again, **Then** the table is
   unchanged in content.
3. **Given** a month whose file is missing, **When** it is materialized, **Then** the file is
   downloaded first.

### Edge Cases

- TLC files contain a few trips whose pickup is outside the file's month (some in 2008 or
  2009): a new cleaning rule drops them, so each month's partition holds only its own month.
- The 2025 files add `cbd_congestion_fee`: the schema merges on the partition write; earlier
  months stay null in Bronze and 0 in Silver.
- A month not yet published by TLC: the download fails with the HTTP status, nothing is written.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The analysis window MUST be two seasons, Oct-Mar 2023/24 (no fee) and Oct-Mar
  2024/25 (fee from January), twelve monthly partitions.
- **FR-002**: Bronze and Silver MUST be partitioned by `source_month` and written per month with
  a predicate overwrite.
- **FR-003**: Dagster MUST expose Bronze and Silver as monthly-partitioned assets and Gold as an
  unpartitioned asset that depends on all Silver partitions.
- **FR-004**: Silver MUST drop trips whose pickup month differs from the file's month.
- **FR-005**: Gold MUST include `gold_season_comparison` (Manhattan, per season and period:
  trips per day, average fare, duration, distance, congestion fee) and `gold_policy_effect`
  (per metric: policy-season change, prior-season change, difference in percentage points).
- **FR-006**: The existing Gold tables MUST keep their meaning by covering the policy season only.
- **FR-007**: The how-to-run check MUST ingest month by month, re-run one month and verify the
  counts did not change, and verify the numbers quoted in the README.

### Key Entities

- **Month partition**: one TLC file's trips, in Bronze and in Silver.
- **Season**: Oct of year Y to Mar of Y+1, labelled `2023-24` or `2024-25`; **period**:
  `Oct-Dec` or `Jan-Mar`.
- **Policy effect**: a metric's seasonal change in the policy season minus the same change in the
  prior season.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: The README's headline is the seasonally controlled estimate, with the raw change
  shown beside it, both from the real data.
- **SC-002**: Adding one month writes one Bronze and one Silver partition; incremental and full
  builds give identical Gold in tests.
- **SC-003**: Re-materializing a month leaves Bronze and Silver row counts unchanged on the real
  data, in CI.
- **SC-004**: All earlier checks still pass; new tests cover partitions, idempotency, the new
  rule and the estimate.

## Assumptions

- The season effect is the same in both years apart from the fee (parallel trends). The README
  says this, and that other 2025 changes (ride-hailing, weather) are not separated.
- Yellow taxis only, as before.

## Clarifications

### Session 2026-11-27

- Q: Static month list or open-ended monthly partitions? → A: A static list of the twelve
  analysis months. The question is about one policy date; open-ended months would grow the
  download without changing the estimate.
- Q: Compare totals or per-day? → A: Per day: Oct-Dec has 92 days, Jan-Mar 90 or 91.
- Q: Percentage change or absolute? → A: Percentage change per season, difference in
  percentage points, so the trip and fare metrics read on the same scale.
