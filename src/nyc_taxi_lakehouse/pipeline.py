"""The medallion pipeline: Bronze -> Silver -> Gold, and the data-quality measurements.

This is the only implementation. The Dagster assets (definitions.py) and the
standalone scripts (bronze.py, silver.py, gold.py) both call it, and
tests/test_pipeline.py runs it end to end on a few hand-made rows.

Delta tables are read with the `deltalake` package and handed to DuckDB as Arrow
datasets, so DuckDB does not need to download its `delta` extension at run time
(ADR 0003).
"""

from __future__ import annotations

import logging
import os
import tempfile
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import duckdb
from deltalake import DeltaTable, write_deltalake

log = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONGESTION_PRICING_START = "2025-01-01"
MAX_REMOVED_SHARE = 0.30  # Silver may drop at most 30% of Bronze as invalid (it drops ~19%)

# Two Oct-Mar seasons, one without the congestion fee and one with it from January (ADR 0007).
# The change from Oct-Dec to Jan-Mar in the earlier season is what winter alone does.
CONTROL_SEASON, POLICY_SEASON = "2023-24", "2024-25"
MONTHS = [
    "2023-10", "2023-11", "2023-12", "2024-01", "2024-02", "2024-03",
    "2024-10", "2024-11", "2024-12", "2025-01", "2025-02", "2025-03",
]  # fmt: skip


def season_of(month: str) -> tuple[str, str]:
    """('2024-25', 'Jan-Mar') for '2025-02': the Oct-Mar season and the half it falls in."""
    year, mm = int(month[:4]), int(month[5:7])
    if mm >= 10:
        return f"{year}-{str(year + 1)[2:]}", "Oct-Dec"
    if mm <= 3:
        return f"{year - 1}-{str(year)[2:]}", "Jan-Mar"
    raise ValueError(f"{month} is outside the Oct-Mar seasons")


@dataclass(frozen=True)
class LakehousePaths:
    """Where each layer lives, under one data folder (data/ by default, a temp folder in tests)."""

    data_dir: Path = PROJECT_ROOT / "data"

    @property
    def raw_dir(self) -> Path:
        return self.data_dir / "raw"

    @property
    def zones_csv(self) -> Path:
        return self.raw_dir / "taxi_zone_lookup.csv"

    @property
    def bronze(self) -> Path:
        return self.data_dir / "lakehouse" / "bronze"

    @property
    def silver(self) -> Path:
        return self.data_dir / "lakehouse" / "silver"

    @property
    def gold_dir(self) -> Path:
        return self.data_dir / "lakehouse" / "gold"

    def gold(self, name: str) -> Path:
        return self.gold_dir / name


def raw_file(paths: LakehousePaths, month: str) -> Path:
    return paths.raw_dir / f"yellow_tripdata_{month}.parquet"


# DuckDB takes 80% of RAM by default. Gold aggregates 36 million Silver rows next to Dagster and
# other processes, so DuckDB is capped and spills to disk past the cap. Override with
# DUCKDB_MEMORY_LIMIT (for example "8GB").
DUCKDB_MEMORY_LIMIT = os.environ.get("DUCKDB_MEMORY_LIMIT", "2GB")


def duckdb_connection() -> duckdb.DuckDBPyConnection:
    """A DuckDB connection with a memory cap and a spill directory."""
    con = duckdb.connect()
    con.execute(f"SET memory_limit = '{DUCKDB_MEMORY_LIMIT}'")
    con.execute(f"SET temp_directory = '{tempfile.gettempdir()}/duckdb_spill'")
    return con


def connect(**tables: Path) -> duckdb.DuckDBPyConnection:
    """DuckDB connection with each Delta table registered as a view under the given name."""
    con = duckdb_connection()
    for name, path in tables.items():
        con.register(name, DeltaTable(str(path)).to_pyarrow_dataset())
    return con


# --------------------------------------------------------------------------- Bronze


def ingest_bronze_month(paths: LakehousePaths, month: str) -> int:
    """Write one TLC file to its Bronze partition, as is, plus ingestion metadata.

    The partition is replaced in one Delta commit (a predicate overwrite on `source_month`), so
    running a month again gives the same table, and no other month is touched (ADR 0006). The
    schema merges, so the 2025 files' cbd_congestion_fee joins the table and earlier months
    stay null.
    """
    parquet_path = raw_file(paths, month)
    if not parquet_path.exists():
        raise FileNotFoundError(f"{parquet_path} not found: download it first")
    paths.bronze.parent.mkdir(parents=True, exist_ok=True)
    ingested_at = datetime.now(UTC)
    con = duckdb_connection()
    table = con.sql(
        f"""
        SELECT *,
            TIMESTAMP '{ingested_at:%Y-%m-%d %H:%M:%S}' AS _ingested_at,
            '{parquet_path.name}' AS _source_file,
            '{month}' AS source_month
        FROM '{parquet_path.as_posix()}'
        """
    ).to_arrow_table()
    con.close()
    write_deltalake(
        str(paths.bronze),
        table,
        mode="overwrite",
        predicate=f"source_month = '{month}'",
        partition_by=["source_month"],
        schema_mode="merge",
    )
    log.info("[bronze] %s: %s rows", month, f"{table.num_rows:,}")
    return table.num_rows


def available_months(paths: LakehousePaths) -> list[str]:
    """Analysis months whose raw file is on disk, in order."""
    return [m for m in MONTHS if raw_file(paths, m).exists()]


def ingest_bronze(paths: LakehousePaths) -> int:
    """Every downloaded month into Bronze, one partition at a time."""
    months = available_months(paths)
    if not months:
        raise FileNotFoundError(
            f"no yellow_tripdata_<month>.parquet for {MONTHS} in {paths.raw_dir}"
        )
    return sum(ingest_bronze_month(paths, m) for m in months)


# --------------------------------------------------------------------------- Silver

# Rules a trip must meet to reach Silver. Each one removes a clear data-entry error.
SILVER_RULES = """
    fare_amount > 0
    AND total_amount > 0
    AND trip_distance > 0
    AND trip_distance < 100
    AND passenger_count BETWEEN 1 AND 6
    AND tpep_dropoff_datetime > tpep_pickup_datetime
    AND date_diff('minute', tpep_pickup_datetime, tpep_dropoff_datetime) BETWEEN 1 AND 1440
    AND strftime(tpep_pickup_datetime, '%Y-%m') = source_month
"""

SILVER_SQL = f"""
WITH cleaned AS (
    SELECT
        VendorID                        AS vendor_id,
        tpep_pickup_datetime            AS pickup_datetime,
        tpep_dropoff_datetime           AS dropoff_datetime,
        passenger_count,
        trip_distance,
        payment_type,
        PULocationID                    AS pickup_location_id,
        DOLocationID                    AS dropoff_location_id,
        fare_amount,
        tip_amount,
        tolls_amount,
        total_amount,
        congestion_surcharge,
        COALESCE(cbd_congestion_fee, 0) AS cbd_congestion_fee,
        _source_file,
        source_month,
        date_diff('minute', tpep_pickup_datetime, tpep_dropoff_datetime) AS trip_duration_min
    FROM bronze
    WHERE source_month = $month AND {SILVER_RULES}
)
SELECT
    c.*,
    EXTRACT(hour FROM c.pickup_datetime)   AS pickup_hour,
    dayname(c.pickup_datetime)             AS pickup_day_of_week,
    date_trunc('month', c.pickup_datetime) AS pickup_month,
    CASE
        WHEN c.pickup_datetime >= TIMESTAMP '{CONGESTION_PRICING_START}' THEN 'after'
        ELSE 'before'
    END                                    AS congestion_era,
    $season                                AS season,
    $period                                AS period,
    pu.Zone                                AS pickup_zone,
    pu.Borough                             AS pickup_borough,
    dz.Zone                                AS dropoff_zone,
    dz.Borough                             AS dropoff_borough
FROM cleaned c
LEFT JOIN zones pu ON c.pickup_location_id = pu.LocationID
LEFT JOIN zones dz ON c.dropoff_location_id = dz.LocationID
"""


def build_silver_month(paths: LakehousePaths, month: str) -> int:
    """Clean and enrich one Bronze month into its Silver partition; return its row count."""
    season, period = season_of(month)
    con = connect(bronze_table=paths.bronze)
    # Before any 2025 month is loaded, Bronze has no cbd_congestion_fee column yet.
    fee = (
        ""
        if "cbd_congestion_fee" in columns(paths.bronze)
        else ", CAST(NULL AS DOUBLE) AS cbd_congestion_fee"
    )
    con.execute(f"CREATE VIEW bronze AS SELECT *{fee} FROM bronze_table")
    con.execute(f"CREATE VIEW zones AS SELECT * FROM read_csv_auto('{paths.zones_csv.as_posix()}')")
    table = con.execute(
        SILVER_SQL, {"month": month, "season": season, "period": period}
    ).to_arrow_table()
    con.close()
    if table is None:  # DuckDB returns no table only when the statement produced no result set
        raise RuntimeError(f"Silver query for {month} returned no result set")
    write_deltalake(
        str(paths.silver),
        table,
        mode="overwrite",
        predicate=f"source_month = '{month}'",
        partition_by=["source_month"],
        schema_mode="merge",
    )
    log.info("[silver] %s: %s clean rows", month, f"{table.num_rows:,}")
    return table.num_rows


def bronze_months(paths: LakehousePaths) -> list[str]:
    return [
        row[0]
        for row in connect(b=paths.bronze)
        .execute("SELECT DISTINCT source_month FROM b ORDER BY 1")
        .fetchall()
    ]


def build_silver(paths: LakehousePaths) -> int:
    """Every Bronze month into Silver, one partition at a time."""
    return sum(build_silver_month(paths, m) for m in bronze_months(paths))


# --------------------------------------------------------------------------- Gold

# The four original tables describe the policy season (Oct 2024 - Mar 2025), as before. The two
# season tables compare it with the season a year earlier to separate the fee from winter.
SEASON_METRICS = """
    COUNT(*) / COUNT(DISTINCT CAST(pickup_datetime AS DATE)) AS trips_per_day,
    AVG(fare_amount)                                         AS avg_fare,
    AVG(trip_duration_min)                                   AS avg_duration_min,
    AVG(trip_distance)                                       AS avg_distance,
    AVG(cbd_congestion_fee)                                  AS avg_congestion_fee
"""
POLICY_METRICS = ["trips_per_day", "avg_fare", "avg_duration_min", "avg_distance"]


def _change(metric: str, season: str) -> str:
    """SQL for a metric's Oct-Dec -> Jan-Mar change in one season, in percent."""

    def half(period: str) -> str:
        return f"MAX(CASE WHEN season = '{season}' AND period = '{period}' THEN {metric} END)"

    return f"ROUND(100 * ({half('Jan-Mar')} / {half('Oct-Dec')} - 1), 2)"


GOLD_QUERIES: dict[str, str] = {
    # Congestion pricing: Manhattan pickups before vs after, policy season only.
    "gold_congestion_impact": f"""
        SELECT
            congestion_era,
            COUNT(*)                          AS trips,
            ROUND(AVG(fare_amount), 2)        AS avg_fare,
            ROUND(AVG(tip_amount), 2)         AS avg_tip,
            ROUND(AVG(trip_distance), 2)      AS avg_distance,
            ROUND(AVG(trip_duration_min), 1)  AS avg_duration_min,
            ROUND(AVG(cbd_congestion_fee), 3) AS avg_congestion_fee
        FROM silver
        WHERE pickup_borough = 'Manhattan' AND season = '{POLICY_SEASON}'
        GROUP BY congestion_era
        ORDER BY congestion_era
    """,
    "gold_demand_by_hour": f"""
        SELECT
            pickup_hour,
            congestion_era,
            COUNT(*)                   AS trips,
            ROUND(AVG(fare_amount), 2) AS avg_fare
        FROM silver
        WHERE season = '{POLICY_SEASON}'
        GROUP BY pickup_hour, congestion_era
        ORDER BY pickup_hour, congestion_era
    """,
    "gold_revenue_by_borough": f"""
        SELECT
            pickup_borough,
            congestion_era,
            COUNT(*)                     AS trips,
            ROUND(SUM(total_amount), 2)  AS total_revenue,
            ROUND(AVG(total_amount), 2)  AS avg_revenue_per_trip
        FROM silver
        WHERE pickup_borough IS NOT NULL AND season = '{POLICY_SEASON}'
        GROUP BY pickup_borough, congestion_era
        ORDER BY total_revenue DESC
    """,
    "gold_top_routes": f"""
        SELECT
            pickup_zone,
            dropoff_zone,
            COUNT(*)                   AS trips,
            ROUND(AVG(fare_amount), 2) AS avg_fare
        FROM silver
        WHERE pickup_zone IS NOT NULL AND dropoff_zone IS NOT NULL AND season = '{POLICY_SEASON}'
        GROUP BY pickup_zone, dropoff_zone
        ORDER BY trips DESC
        LIMIT 20
    """,
    # Manhattan pickups in each half of each season. Trips per day, because Oct-Dec has 92 days
    # and Jan-Mar 90 or 91.
    "gold_season_comparison": f"""
        SELECT season, period, COUNT(*) AS trips,
            COUNT(DISTINCT CAST(pickup_datetime AS DATE)) AS days,
            {SEASON_METRICS}
        FROM silver
        WHERE pickup_borough = 'Manhattan'
        GROUP BY season, period
        ORDER BY season, period DESC
    """,
    # The estimate (ADR 0007): how much more each metric changed from Oct-Dec to Jan-Mar in the
    # season with the fee than in the season before it, in percentage points.
    "gold_policy_effect": "\nUNION ALL\n".join(
        f"""
        SELECT
            '{metric}' AS metric,
            {_change(metric, POLICY_SEASON)} AS change_with_fee_pct,
            {_change(metric, CONTROL_SEASON)} AS change_year_before_pct
        FROM season_comparison
        """
        for metric in POLICY_METRICS
    ),
}


POLICY_EFFECT_SQL = """
    SELECT metric, change_with_fee_pct, change_year_before_pct,
           ROUND(change_with_fee_pct - change_year_before_pct, 2) AS effect_pp
    FROM ({union})
"""


def build_gold(paths: LakehousePaths) -> dict[str, int]:
    """Write every Gold table from Silver; return the row count of each."""
    paths.gold_dir.mkdir(parents=True, exist_ok=True)
    con = connect(silver=paths.silver)
    # A table, not a view: the estimate reads it once per metric, and a view would scan all of
    # Silver four times at once (that ran an 8 GB machine out of memory).
    con.execute(f"CREATE TEMP TABLE season_comparison AS {GOLD_QUERIES['gold_season_comparison']}")
    counts = {}
    for name, query in GOLD_QUERIES.items():
        if name == "gold_policy_effect":
            query = POLICY_EFFECT_SQL.format(union=query)
        table = con.sql(query).to_arrow_table()
        write_deltalake(str(paths.gold(name)), table, mode="overwrite", schema_mode="overwrite")
        counts[name] = table.num_rows
        log.info("[gold] %s: %s rows", name, f"{table.num_rows:,}")
    con.close()
    return counts


# --------------------------------------------------------------------------- quality measurements


def scalar(sql: str, **tables: Path) -> float | int | None:
    """Run a one-value query over the named Delta tables."""
    con = connect(**tables)
    value = con.execute(sql).fetchall()[0][0]
    con.close()
    return value


def count_rows(path: Path) -> int:
    return int(scalar("SELECT COUNT(*) FROM t", t=path) or 0)


def count_violations(path: Path, condition: str) -> int:
    """Rows of the Delta table at `path` that match `condition` (rows that should not exist)."""
    return int(scalar(f"SELECT COUNT(*) FROM t WHERE {condition}", t=path) or 0)


def columns(path: Path) -> list[str]:
    return [field.name for field in DeltaTable(str(path)).schema().fields]
