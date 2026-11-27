"""Monthly partitions: adding or redoing a month touches only that month (ADR 0006)."""

import shutil

import pandas as pd
from conftest import SEASON_FILES
from deltalake import DeltaTable
from pipeline import (
    GOLD_QUERIES,
    LakehousePaths,
    build_gold,
    build_silver,
    build_silver_month,
    ingest_bronze,
    ingest_bronze_month,
    season_of,
)

MONTHS = list(SEASON_FILES)


def gold_frames(paths):
    out = {}
    for name in GOLD_QUERIES:
        df = DeltaTable(str(paths.gold(name))).to_pandas()
        out[name] = df.sort_values(list(df.columns)).reset_index(drop=True)
    return out


def test_season_and_period_of_a_month():
    assert season_of("2023-10") == ("2023-24", "Oct-Dec")
    assert season_of("2024-03") == ("2023-24", "Jan-Mar")
    assert season_of("2025-01") == ("2024-25", "Jan-Mar")


def test_month_by_month_equals_all_at_once(season_paths, tmp_path):
    # all at once
    ingest_bronze(season_paths)
    build_silver(season_paths)
    build_gold(season_paths)
    full = gold_frames(season_paths)

    # one month at a time, in a different order, with a month redone after a later one
    inc = LakehousePaths(tmp_path / "incremental")
    shutil.copytree(season_paths.raw_dir, inc.raw_dir)
    for month in ["2024-12", "2023-12", "2025-01", "2024-01", "2023-12"]:
        ingest_bronze_month(inc, month)
        build_silver_month(inc, month)
    build_gold(inc)
    incremental = gold_frames(inc)

    for name in GOLD_QUERIES:
        pd.testing.assert_frame_equal(full[name], incremental[name], check_dtype=False)


def test_redoing_a_month_replaces_only_its_partition(season_paths):
    ingest_bronze(season_paths)
    build_silver(season_paths)
    before = DeltaTable(str(season_paths.silver)).to_pandas()

    ingest_bronze_month(season_paths, "2024-01")
    build_silver_month(season_paths, "2024-01")
    after = DeltaTable(str(season_paths.silver)).to_pandas()
    assert len(after) == len(before)
    assert (
        after.groupby("source_month").size().to_dict()
        == before.groupby("source_month").size().to_dict()
    )

    last = DeltaTable(str(season_paths.silver)).history(1)[0]
    assert last["operation"] == "WRITE"
    assert "2024-01" in str(last["operationParameters"].get("predicate"))
    metrics = last["operationMetrics"]
    assert metrics["num_removed_files"] >= 1  # the old 2024-01 file
    files_now = DeltaTable(str(season_paths.silver)).file_uris()
    assert sum("source_month=2024-01" in f for f in files_now) == 1
    assert sum("source_month=2023-12" in f for f in files_now) == 1  # untouched


def test_the_estimate_removes_the_seasonal_change(season_paths):
    ingest_bronze(season_paths)
    build_silver(season_paths)
    build_gold(season_paths)
    effect = (
        DeltaTable(str(season_paths.gold("gold_policy_effect"))).to_pandas().set_index("metric")
    )
    trips = effect.loc["trips_per_day"]
    assert trips["change_with_fee_pct"] == -15.0
    assert trips["change_year_before_pct"] == -10.0
    assert trips["effect_pp"] == -5.0
    assert effect.loc["avg_fare", "effect_pp"] == 10.0
    seasons = DeltaTable(str(season_paths.gold("gold_season_comparison"))).to_pandas()
    assert set(zip(seasons["season"], seasons["period"], strict=True)) == {
        ("2023-24", "Oct-Dec"),
        ("2023-24", "Jan-Mar"),
        ("2024-25", "Oct-Dec"),
        ("2024-25", "Jan-Mar"),
    }
    # the original tables still describe the policy season only
    impact = (
        DeltaTable(str(season_paths.gold("gold_congestion_impact")))
        .to_pandas()
        .set_index("congestion_era")
    )
    assert impact.loc["before", "trips"] == 20 and impact.loc["after", "trips"] == 17
