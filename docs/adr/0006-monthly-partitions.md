# 0006. Bronze and Silver partitioned by month, written with predicate overwrites

**Status:** Accepted

## Context
Every run rebuilt Bronze and Silver from all the files. Adding a month meant rewriting every
earlier one, and redoing one month after a fix meant redoing all of them.

## Decision
- Bronze and Silver are partitioned by `source_month`, the month of the TLC file.
- Each month is written with `write_deltalake(mode="overwrite", predicate="source_month = '...'",
  schema_mode="merge")`: one Delta commit replaces that month's files and touches no other
  month. Running a month again gives the same table.
- In Dagster, `bronze_trips` and `silver_trips` are partitioned by the twelve analysis months
  (`StaticPartitionsDefinition`). Materializing a month downloads its file if it is missing.
  `gold_tables` is unpartitioned and reads every Silver month; it is small enough to rebuild.
- A new Silver rule drops trips whose pickup month is not the file's month (TLC files hold a
  few, some dated 2008 or 2009), so each partition holds only its own month.

## Alternatives considered
- **Append and delete.** Two commits; a reader between them sees the month twice or not at all.
- **MERGE on a trip key.** TLC trips have no identifier.
- **Monthly partitions over every month.** The six months between the two seasons are not part
  of the question and would only add downloads.

## Consequences
- Tests build the same lakehouse month by month (in a shuffled order, with a month redone) and
  all at once, and require identical Gold tables; they also check that redoing a month removes
  only that month's file.
- The how-to-run check ingests the real data one month per Dagster run and re-runs one month,
  requiring the row counts to stay the same.
