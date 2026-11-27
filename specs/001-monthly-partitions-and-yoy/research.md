# Research

## Seasonal control: prior-year difference
- **Decision**: estimate = (Jan-Mar / Oct-Dec − 1) in 2024/25 minus the same in 2023/24, per
  Manhattan metric, trips per day.
- **Rationale**: removes the part of the winter change that happens every year. Needs only six
  more months of the same source.
- **Alternatives**: Manhattan vs outer boroughs in the same season (the fee affects trips to
  Manhattan from everywhere, so the outer boroughs are not untreated); a time-series model with
  seasonality (needs years of data for little gain at this level).

## Partitioning and writes
- **Decision**: partition on `source_month` (the file's month); write with
  `write_deltalake(mode="overwrite", predicate="source_month = '...'", schema_mode="merge")`.
- **Rationale**: one month is the natural unit of the source; predicate overwrite replaces it
  atomically and is idempotent; schema merge absorbs the 2025 column.
- **Alternatives**: append plus delete (two commits, not atomic); MERGE on a trip key (TLC has
  no trip id).

## Dagster partitions
- **Decision**: StaticPartitionsDefinition of the twelve months for Bronze and Silver; Gold
  unpartitioned, depending on all Silver partitions.
- **Alternatives**: MonthlyPartitionsDefinition (would include the six months between the
  seasons, which the analysis does not use).
