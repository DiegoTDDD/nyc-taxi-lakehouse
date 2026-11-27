"""The Dagster graph: materialize everything on the tiny lakehouse, then break Silver on purpose."""

import definitions as d
import pandas as pd
from dagster import materialize
from deltalake import write_deltalake

CHECKS = list(d.defs.asset_checks)
MONTHLY = [d.bronze_trips, d.silver_trips]


def _checks_for(*assets):
    keys = {a.key for a in assets}
    return [c for c in CHECKS if {k.asset_key for k in c.check_keys} & keys]


class Runs:
    """The results of several runs, read as one."""

    def __init__(self, results):
        self.results = results

    @property
    def success(self):
        return all(r.success for r in self.results)

    def get_asset_check_evaluations(self):
        return [e for r in self.results for e in r.get_asset_check_evaluations()]


def run_all(paths, months=("2024-12", "2025-01"), **kwargs):
    """Same as materializing every month in the UI, then Gold: every asset and every check.
    A run that fails stops the sequence, as a failed partition run would."""
    # The sample drops 6 of 11 rows on purpose (5 of 8 in December); real TLC data drops ~19%.
    resources = {"lakehouse": d.Lakehouse(data_dir=str(paths.data_dir), max_removed_share=0.7)}
    results = []
    for month in months:
        r = materialize(
            [*MONTHLY, *_checks_for(*MONTHLY)], partition_key=month, resources=resources, **kwargs
        )
        results.append(r)
        if not r.success:
            return Runs(results)
    results.append(
        materialize([d.gold_tables, *_checks_for(d.gold_tables)], resources=resources, **kwargs)
    )
    return Runs(results)


def check_results(result):
    """check name -> passed (the last evaluation of each check)."""
    return {e.check_name: e.passed for e in result.get_asset_check_evaluations()}


def test_definitions_load():
    assert d.defs.get_repository_def().get_all_jobs() is not None


def test_materialize_all_runs_every_check(paths):
    # Real TLC data has almost every zone resolved; this sample has 1 of 5 unknown on purpose.
    result = run_all(paths)
    assert result.success
    checks = check_results(result)
    assert len(checks) == 11
    failed = {name for name, passed in checks.items() if not passed}
    # both warnings, not blocking: an unknown zone on purpose, and this sample has one season only
    assert failed == {"silver_zones_resolved", "gold_policy_effect_is_complete"}


def test_both_seasons_give_a_complete_estimate(season_paths):
    result = run_all(season_paths, months=("2023-12", "2024-01", "2024-12", "2025-01"))
    assert result.success
    checks = check_results(result)
    assert checks["gold_policy_effect_is_complete"] is True
    # With two seasons in Silver, Gold still reconciles with the policy season's rows.
    assert checks["gold_demand_reconciles_with_silver"] is True
    failed = {name for name, passed in checks.items() if not passed}
    assert failed <= {"silver_zones_resolved"}, failed


def test_blocking_check_stops_bad_silver_reaching_gold(paths, monkeypatch):
    # Make Silver keep a negative fare: the blocking check must fail before Gold is built.
    import pipeline

    real = pipeline.build_silver_month

    def leaky_silver(p, month):
        rows = real(p, month)
        bad = pd.DataFrame(d_row(p))
        write_deltalake(str(p.silver), bad, mode="append", schema_mode="merge")
        return rows + 1

    monkeypatch.setattr(d, "build_silver_month", leaky_silver)
    result = run_all(paths, raise_on_error=False)
    assert not result.success
    assert check_results(result)["silver_no_negative_fares"] is False
    assert not paths.gold("gold_demand_by_hour").exists()


def d_row(p):
    from deltalake import DeltaTable

    one = DeltaTable(str(p.silver)).to_pandas().head(1).copy()
    one["fare_amount"] = -1.0
    return one
