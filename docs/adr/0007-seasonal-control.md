# 0007. The fee's effect is measured against the same months a year earlier

**Status:** Accepted

## Context
The fee started on 1 January 2025. Comparing Oct-Dec 2024 with Jan-Mar 2025 mixes the fee with
winter, and the README said so. With only those six months the two cannot be separated.

## Decision
- Add the same six months one year earlier (Oct 2023 - Mar 2024), when there was no fee.
- For each Manhattan metric, compute the change from Oct-Dec to Jan-Mar in each season. The
  estimate is the change in the season with the fee minus the change in the season without it,
  in percentage points (`gold_policy_effect`; the inputs are in `gold_season_comparison`).
- Compare trips per day, not totals: Oct-Dec has 92 days, Jan-Mar 90 or 91.
- The four original Gold tables keep describing the policy season only, so their numbers keep
  their meaning.

## Result on the real data
Trips per day fell 8.8% from Oct-Dec 2024 to Jan-Mar 2025, and 8.4% over the same months a year
earlier: the fee accounts for about 0.4 points of the 10.7% drop in trips the raw comparison
shows. Trip duration fell 15.2% against 11.6% a year earlier (3.6 points attributable to the
fee), fares 10.1% against 7.8% (2.25 points), distance 4.3% in both years (none).

## Alternatives considered
- **Manhattan against the outer boroughs in the same months.** The fee affects trips into
  Manhattan from everywhere, so the outer boroughs are not an untreated group.
- **A time-series model with seasonality.** Needs several years of data for the same purpose.

## Consequences
- The estimate assumes winter changes taxi use the same way in both years (parallel trends).
  Other changes between the two years (ride-hailing prices, weather) are not separated; the
  README says so.
- The download grows from about 360 MB to about 700 MB.
