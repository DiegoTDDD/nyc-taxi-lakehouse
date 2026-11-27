# 0002. Data quality as Dagster asset checks; the critical ones block the next layer

**Status:** Accepted. Before this there were two non-blocking checks on Silver. The row counts below are from the first version, six months of data; since [ADR 0007](0007-seasonal-control.md) the lakehouse holds twelve months (42.1 million Bronze rows, 36.0 million in Silver) and the reasoning still holds.

## Context
Silver removes about 19% of Bronze as invalid (14.5% over the twelve months used since ADR 0007). A bug in the cleaning rules, or a change in the source files, could let bad rows reach Gold, and with them the published numbers. The checks also need to show up where the pipeline is run and watched.

## Decision
Ten asset checks in `definitions.py` at first, eleven today (ADR 0007 added the last row), each attached to the asset it measures:

| Layer | Check | Blocking |
|---|---|---|
| Bronze | not empty | yes |
| Bronze | 2025 files bring `cbd_congestion_fee` | warning |
| Silver | no non-positive fares or totals | yes |
| Silver | durations between 1 minute and 24 hours | yes |
| Silver | distance, passengers and timestamps within the cleaning rules | yes |
| Silver | no nulls in the columns Gold groups or sums by | yes |
| Silver | Silver ≤ Bronze, and at most 30% of rows removed | yes |
| Silver | at most 1% of pickup zones unmatched in the lookup | warning |
| Gold | trips in `gold_demand_by_hour` equal the fee season's Silver rows | no |
| Gold | the congestion comparison has both eras | no |
| Gold | the estimate has all four season halves for every metric | no |

A blocking check that fails stops the run before the next asset is built. A non-blocking check that fails does not fail the `dagster` command, so the how-to-run check searches the run output and fails on any check that did not pass (it caught a stale Gold check this way). The 30% limit is a setting on the `Lakehouse` resource.

## Alternatives considered
- **Great Expectations or Soda.** Richer rule libraries and reports, but another tool and its configuration, for rules that each fit in one SQL condition.
- **Checks only in tests.** Tests prove the code on sample rows. Asset checks measure the real data on every run.

## Consequences
- Bad Silver cannot reach Gold. `tests/test_definitions.py` plants a negative fare and checks that the run fails and Gold is not written.
- Each check is one more query over Silver. On 18 million rows that takes seconds.
