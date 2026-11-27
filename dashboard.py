"""NYC Taxi Lakehouse — Streamlit dashboard reading the Gold Parquet tables.

The headline is the congestion pricing impact (Jan 2025) on Manhattan trips, with the
seasonal change measured one year earlier taken out (ADR 0007).
"""

from pathlib import Path

import duckdb
import pandas as pd
import plotly.express as px
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parent
GOLD_DIR = PROJECT_ROOT / "data" / "gold_parquet"

st.set_page_config(page_title="NYC Taxi Lakehouse", page_icon="🚕", layout="wide")


# Streamlit Cloud updates a running app in place on a push and keeps cached results whose
# function code did not change; the file's modification time in the arguments makes a new
# committed file replace the cached one.
@st.cache_data
def _read_gold(table_name: str, mtime: float) -> pd.DataFrame:
    """Read a Gold Parquet table into a pandas DataFrame via DuckDB."""
    table_path = GOLD_DIR / f"{table_name}.parquet"
    con = duckdb.connect()
    df = con.execute(f"SELECT * FROM read_parquet('{table_path.as_posix()}')").df()
    con.close()
    return df


def load_gold(table_name: str) -> pd.DataFrame:
    return _read_gold(table_name, (GOLD_DIR / f"{table_name}.parquet").stat().st_mtime)


st.title("🚕 NYC Yellow Taxi — Lakehouse Analytics")
st.caption(
    "A medallion-architecture lakehouse (Bronze → Silver → Gold) over 42M trips in two "
    "Oct-Mar seasons, built with Delta Lake, DuckDB and Dagster. Headline: the impact of NYC's "
    "January 2025 congestion pricing, with the seasonal effect removed."
)

if not GOLD_DIR.exists():
    st.error(
        "Gold tables not found. Run the pipeline first "
        "(via Dagster 'Materialize all' or the gold.py script)."
    )
    st.stop()

# ---- Section 1: Congestion pricing impact (headline) ----
st.header("Congestion Pricing Impact — Manhattan")

LABELS = {
    "trips_per_day": "Trips per day",
    "avg_fare": "Average fare",
    "avg_duration_min": "Average duration",
    "avg_distance": "Average distance",
}
effect = load_gold("gold_policy_effect").set_index("metric").loc[list(LABELS)]

st.subheader("What the fee changed, once winter is taken out")
st.caption(
    "Every winter, Manhattan taxi use changes from Oct-Dec to Jan-Mar. The fee started on "
    "1 January 2025, so comparing Oct-Dec 2024 with Jan-Mar 2025 mixes the two. The same "
    "comparison one year earlier (no fee) shows what winter alone does; the difference is the "
    "estimate, in percentage points."
)
cols = st.columns(len(LABELS))
for col, (metric, label) in zip(cols, LABELS.items(), strict=True):
    row = effect.loc[metric]
    col.metric(
        label,
        f"{row['effect_pp']:+.1f} pp".replace("-0.0", "0.0").replace("+0.0", "0.0"),
        f"{row['change_with_fee_pct']:+.1f}% with the fee vs {row['change_year_before_pct']:+.1f}% a year earlier",
        delta_color="off",
    )

chart = effect.reset_index().assign(metric=lambda d: d["metric"].map(LABELS))
chart = chart.melt(
    id_vars="metric",
    value_vars=["change_year_before_pct", "change_with_fee_pct"],
    var_name="season",
    value_name="change_pct",
)
chart["season"] = chart["season"].map(
    {"change_year_before_pct": "2023-24 (no fee)", "change_with_fee_pct": "2024-25 (fee from Jan)"}
)
fig = px.bar(
    chart, x="metric", y="change_pct", color="season", barmode="group",
    labels={"metric": "", "change_pct": "Change Oct-Dec → Jan-Mar (%)", "season": ""},
    color_discrete_map={"2023-24 (no fee)": "#9aa5b1", "2024-25 (fee from Jan)": "#e8a317"},
)  # fmt: skip
st.plotly_chart(fig, width="stretch")

trips, duration = effect.loc["trips_per_day"], effect.loc["avg_duration_min"]
st.info(
    f"Trips per day fell {abs(trips['change_with_fee_pct']):.1f}% after the fee, but they fell "
    f"{abs(trips['change_year_before_pct']):.1f}% over the same months a year earlier: almost all of "
    f"the drop in trips is winter. The fee's own mark is on the trips that remained: they got "
    f"{abs(duration['effect_pp']):.1f} points shorter in time than winter alone would make them. "
    "This assumes winter would have changed taxi use the same way in both years."
)

impact = load_gold("gold_congestion_impact")
before = impact[impact["congestion_era"] == "before"].iloc[0]
after = impact[impact["congestion_era"] == "after"].iloc[0]


def pct_change(old: float, new: float) -> str:
    return f"{(new - old) / old * 100:+.1f}%"


st.subheader("Raw before and after, Oct-Dec 2024 vs Jan-Mar 2025 (season not removed)")
col1, col2, col3, col4 = st.columns(4)
col1.metric("Trips", f"{after['trips']:,.0f}", pct_change(before["trips"], after["trips"]))
col2.metric(
    "Avg fare", f"${after['avg_fare']:.2f}", pct_change(before["avg_fare"], after["avg_fare"])
)
col3.metric(
    "Avg duration (min)",
    f"{after['avg_duration_min']:.1f}",
    pct_change(before["avg_duration_min"], after["avg_duration_min"]),
)
col4.metric(
    "Avg congestion fee",
    f"${after['avg_congestion_fee']:.3f}",
    "new in 2025",
)

# One colour per era in every chart, and the same order: before, then after.
ERA_COLORS = {"before": "#8EC5FF", "after": "#0B6FD6"}
ERA_ORDER = {"congestion_era": ["before", "after"]}
RAW_NOTE = (
    "Raw comparison, Oct-Dec 2024 against Jan-Mar 2025: winter is not removed here. "
    "The estimate above is the one that removes it."
)

# ---- Section 2: Demand by hour ----
st.header("Demand by Hour of Day")
st.caption(RAW_NOTE)
demand = load_gold("gold_demand_by_hour")
fig_demand = px.line(
    demand,
    x="pickup_hour",
    y="trips",
    color="congestion_era",
    color_discrete_map=ERA_COLORS,
    category_orders=ERA_ORDER,
    markers=True,
    labels={"pickup_hour": "Hour of day", "trips": "Trips", "congestion_era": "Era"},
)
fig_demand.update_layout(margin={"t": 20})
st.plotly_chart(fig_demand, width="stretch")

# ---- Section 3: Revenue by borough ----
st.header("Revenue by Pickup Borough")
st.caption(RAW_NOTE)
revenue = load_gold("gold_revenue_by_borough")
fig_rev = px.bar(
    revenue,
    x="pickup_borough",
    y="total_revenue",
    color="congestion_era",
    color_discrete_map=ERA_COLORS,
    category_orders=ERA_ORDER,
    barmode="group",
    labels={
        "pickup_borough": "Borough",
        "total_revenue": "Total revenue ($)",
        "congestion_era": "Era",
    },
)
fig_rev.update_layout(margin={"t": 20})
st.plotly_chart(fig_rev, width="stretch")

# ---- Section 4: Top routes ----
st.header("Top 20 Routes")
routes = load_gold("gold_top_routes")
routes_display = routes.rename(
    columns={
        "pickup_zone": "From",
        "dropoff_zone": "To",
        "trips": "Trips",
        "avg_fare": "Avg fare ($)",
    }
)
st.dataframe(routes_display, width="stretch", hide_index=True)

st.caption("Data source: NYC TLC Trip Record Data. Pipeline orchestrated with Dagster.")
