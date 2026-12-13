"""
U.S. Medicare enrollment dashboard.

Reads the two dbt marts, either from the CSV exports in S3 (Streamlit Community
Cloud, or locally with S3 settings in .env) or straight from the local Postgres
warehouse. DASHBOARD_DATA_SOURCE=s3|postgres chooses; by default it is s3 when
S3_BUCKET is set and postgres otherwise.

    make streamlit           # S3 exports
    make streamlit-local     # local Postgres marts
"""
import io
import math
import os
from pathlib import Path

import boto3
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from dotenv import load_dotenv

st.set_page_config(page_title="U.S. Medicare Enrollment", layout="wide")

load_dotenv(Path(__file__).resolve().parent.parent / ".env")


def setting(name: str, default: str | None = None) -> str | None:
    """Environment variable first, then Streamlit secrets."""
    value = os.getenv(name)
    if value:
        return value
    try:
        return st.secrets.get(name, default)
    except FileNotFoundError:  # no secrets.toml locally
        return default


S3_BUCKET = setting("S3_BUCKET")
DATA_SOURCE = setting("DASHBOARD_DATA_SOURCE") or ("s3" if S3_BUCKET else "postgres")

MA_COLOR = "#1f4e99"
OM_COLOR = "#9ec1e8"
TOTAL_COLOR = "#2c2c2c"
CMS_URL = ("https://data.cms.gov/summary-statistics-on-beneficiary-enrollment/"
           "medicare-and-medicaid-reports/medicare-monthly-enrollment")

TERRITORIES = ["AS", "GU", "MP", "PR", "VI"]

COUNT_COLUMNS = [
    "total_beneficiaries", "original_medicare_beneficiaries", "medicare_advantage_beneficiaries",
    "ma_penetration_rate", "original_medicare_rate",
]


# -----------------------------
# Data
# -----------------------------
def read_s3_csv(key: str) -> pd.DataFrame:
    s3 = boto3.client(
        "s3",
        region_name=setting("AWS_REGION", "us-east-1"),
        aws_access_key_id=setting("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=setting("AWS_SECRET_ACCESS_KEY"),
    )
    body = s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
    return pd.read_csv(io.BytesIO(body))


def read_postgres(table: str) -> pd.DataFrame:
    from sqlalchemy import create_engine

    engine = create_engine(
        f"postgresql+psycopg2://{os.getenv('POSTGRES_USER')}:{os.getenv('POSTGRES_PASSWORD')}"
        f"@localhost:{os.getenv('POSTGRES_PORT', '5432')}/{os.getenv('POSTGRES_DB')}"
    )
    return pd.read_sql(f"SELECT * FROM dbt_medicare.{table}", engine)


def load(table: str, s3_key: str) -> pd.DataFrame:
    df = read_s3_csv(s3_key) if DATA_SOURCE == "s3" else read_postgres(table)
    df["report_date"] = pd.to_datetime(df["report_date"])
    for col in COUNT_COLUMNS:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


# The exports are rewritten once a month; an hourly refresh picks them up
# without restarting the app.
@st.cache_data(ttl="1h")
def load_national() -> pd.DataFrame:
    df = load("mart_enrollment_national", "exports/mart_enrollment_national/enrollment_national.csv")
    return df.sort_values("report_date").reset_index(drop=True)


@st.cache_data(ttl="1h")
def load_by_state() -> pd.DataFrame:
    return load("mart_enrollment_by_state", "exports/mart_enrollment_by_state/enrollment_by_state.csv")


national = load_national()
by_state = load_by_state()

latest = national.iloc[-1]
year_ago = national[national["report_date"] == latest["report_date"] - pd.DateOffset(years=1)].iloc[0]
latest_label = latest["report_date"].strftime("%B %Y")


def millions(x: float) -> str:
    return f"{x / 1_000_000:.2f}M"


def change(now: float, then: float) -> str:
    diff = now - then
    return f"{diff / 1_000:+,.0f}K ({diff / then:+.1%})"


# -----------------------------
# Header
# -----------------------------
st.title("U.S. Medicare Enrollment")
st.caption(f"Data through {latest_label} · Source: [CMS Medicare Monthly Enrollment]({CMS_URL})")

# -----------------------------
# Row 1: current split and headline numbers
# -----------------------------
col_donut, col_kpi = st.columns([1, 2], vertical_alignment="center")

with col_donut:
    donut = go.Figure(go.Pie(
        values=[latest["medicare_advantage_beneficiaries"], latest["original_medicare_beneficiaries"]],
        labels=["Medicare Advantage", "Original Medicare"],
        hole=0.65,
        sort=False,
        marker_colors=[MA_COLOR, OM_COLOR],
        textinfo="none",
        hovertemplate="%{label}<br>%{value:,.0f} beneficiaries<br>%{percent}<extra></extra>",
    ))
    donut.update_layout(
        annotations=[{
            "text": f"<b>{latest['total_beneficiaries'] / 1_000_000:.1f}M</b><br>beneficiaries",
            "x": 0.5, "y": 0.5, "font_size": 18, "showarrow": False,
        }],
        legend={"orientation": "h", "yanchor": "top", "y": -0.05, "xanchor": "center", "x": 0.5},
        margin={"t": 10, "b": 10, "l": 10, "r": 10},
        height=280,
    )
    st.plotly_chart(donut, width="stretch")

with col_kpi:
    k1, k2, k3 = st.columns(3)
    k1.metric(
        "Total beneficiaries",
        millions(latest["total_beneficiaries"]),
        change(latest["total_beneficiaries"], year_ago["total_beneficiaries"]),
        border=True,
    )
    k2.metric(
        f"Medicare Advantage · {latest['ma_penetration_rate']:.1f}%",
        millions(latest["medicare_advantage_beneficiaries"]),
        change(latest["medicare_advantage_beneficiaries"], year_ago["medicare_advantage_beneficiaries"]),
        border=True,
    )
    k3.metric(
        f"Original Medicare · {latest['original_medicare_rate']:.1f}%",
        millions(latest["original_medicare_beneficiaries"]),
        change(latest["original_medicare_beneficiaries"], year_ago["original_medicare_beneficiaries"]),
        delta_color="off",
        border=True,
    )
    st.caption(
        f"Changes compare {latest_label} with {year_ago['report_date']:%B %Y}. Medicare Advantage share moved "
        f"from {year_ago['ma_penetration_rate']:.1f}% to {latest['ma_penetration_rate']:.1f}% over that year. "
        "Year-over-year comparisons are used because CMS revises the most recent months as late "
        "enrollment records arrive."
    )

st.divider()

# -----------------------------
# Row 2: states
# -----------------------------
st.subheader("Medicare Advantage by state")

# Each year is shown at its latest available month: December for complete
# years, the most recent month for the current year.
snapshots = by_state.groupby("year")["report_date"].max()
years = sorted(snapshots.index)

c_year, c_measure, c_view = st.columns([3, 2, 1])
with c_year:
    year = st.select_slider("Year", options=years, value=years[-1])
with c_measure:
    measure = st.radio(
        "Show",
        ["Penetration rate", "Change from a year earlier"],
        horizontal=True,
    )
with c_view:
    view = st.radio("View", ["Map", "Table"], horizontal=True)

snapshot_date = snapshots[year]
current = by_state[by_state["report_date"] == snapshot_date].copy()
prior = by_state[by_state["report_date"] == snapshot_date - pd.DateOffset(years=1)]
current = current.merge(
    prior[["state", "ma_penetration_rate"]].rename(columns={"ma_penetration_rate": "prior_rate"}),
    on="state",
    how="left",
)
current["rate_change"] = current["ma_penetration_rate"] - current["prior_rate"]
snapshot_label = snapshot_date.strftime("%B %Y")
if measure == "Change from a year earlier" and current["rate_change"].isna().all():
    st.info(f"No data a year before {snapshot_label} to compare with; showing penetration rate.")
    measure = "Penetration rate"

if view == "Map":
    if measure == "Penetration rate":
        color, scale, midpoint, title = "ma_penetration_rate", "Blues", None, "MA share (%)"
        # One fixed scale for every year (states only, as drawn) so years compare directly
        states_max = by_state.loc[~by_state["state"].isin(TERRITORIES), "ma_penetration_rate"].max()
        color_range = [0, math.ceil(states_max / 10) * 10]
    else:
        color, scale, midpoint, title = "rate_change", "RdBu_r", 0, "Change (points)"
        # Clip at the 95th percentile so one large swing does not wash out the rest
        span = max(1.0, round(current["rate_change"].abs().quantile(0.95), 1))
        color_range = [-span, span]
    fig_map = px.choropleth(
        current[~current["state"].isin(TERRITORIES)],
        locations="state",
        locationmode="USA-states",
        scope="usa",
        color=color,
        color_continuous_scale=scale,
        color_continuous_midpoint=midpoint,
        range_color=color_range,
        hover_name="state_name",
        custom_data=["ma_penetration_rate", "rate_change", "total_beneficiaries", "medicare_advantage_beneficiaries"],
    )
    fig_map.update_traces(hovertemplate=(
        "<b>%{hovertext}</b><br>"
        "MA share: %{customdata[0]:.1f}%<br>"
        "Change from a year earlier: %{customdata[1]:+.1f} points<br>"
        "Beneficiaries: %{customdata[2]:,.0f}<br>"
        "In Medicare Advantage: %{customdata[3]:,.0f}<extra></extra>"
    ))
    fig_map.update_geos(fitbounds="locations", visible=False)
    fig_map.update_layout(
        coloraxis_colorbar={"title": title},
        margin={"t": 10, "b": 0, "l": 0, "r": 0},
        height=520,
    )
    col_map, col_rank = st.columns([3, 1], vertical_alignment="center")
    col_map.plotly_chart(fig_map, width="stretch")

    ranked = current[~current["state"].isin(TERRITORIES)].dropna(subset=[color]).sort_values(color)
    fmt = "{:.1f}%" if color == "ma_penetration_rate" else "{:+.1f} pts"
    with col_rank:
        for heading, rows in [("Highest", ranked.tail(5).iloc[::-1]), ("Lowest", ranked.head(5))]:
            st.markdown(f"**{heading}**")
            st.markdown("\n".join(f"- {r.state_name}: {fmt.format(r[color])}" for _, r in rows.iterrows()))
    st.caption(f"As of {snapshot_label}. Territories are listed in the table view.")
else:
    table = current[[
        "state_name", "total_beneficiaries", "medicare_advantage_beneficiaries",
        "original_medicare_beneficiaries", "ma_penetration_rate", "rate_change",
    ]].sort_values("total_beneficiaries", ascending=False)
    st.dataframe(
        table,
        hide_index=True,
        width="stretch",
        height=460,
        column_config={
            "state_name": st.column_config.TextColumn("State or territory"),
            "total_beneficiaries": st.column_config.NumberColumn("Beneficiaries", format="localized"),
            "medicare_advantage_beneficiaries": st.column_config.NumberColumn("Medicare Advantage",
                                                                              format="localized"),
            "original_medicare_beneficiaries": st.column_config.NumberColumn("Original Medicare",
                                                                             format="localized"),
            "ma_penetration_rate": st.column_config.ProgressColumn("MA share", format="%.1f%%",
                                                                   min_value=0, max_value=100),
            "rate_change": st.column_config.NumberColumn("Change (points)", format="%+.1f"),
        },
    )
    st.caption(f"As of {snapshot_label}. Blank values are counts CMS suppresses for privacy.")

st.divider()

# -----------------------------
# Row 3: national trends
# -----------------------------
st.subheader("National trends since 2013")
col_line, col_area = st.columns(2)

with col_line:
    fig_line = go.Figure()
    for col, name, colour in [
        ("total_beneficiaries", "Total", TOTAL_COLOR),
        ("medicare_advantage_beneficiaries", "Medicare Advantage", MA_COLOR),
        ("original_medicare_beneficiaries", "Original Medicare", OM_COLOR),
    ]:
        fig_line.add_trace(go.Scatter(
            x=national["report_date"],
            y=national[col] / 1_000_000,
            name=name,
            line={"color": colour, "width": 2},
            hovertemplate="%{y:.2f}M",
        ))
    fig_line.update_layout(
        title="Beneficiaries (millions)",
        hovermode="x unified",
        yaxis_ticksuffix="M",
        legend={"orientation": "h", "yanchor": "top", "y": -0.1, "xanchor": "center", "x": 0.5},
        margin={"t": 50, "b": 40, "l": 50, "r": 20},
        height=400,
    )
    st.plotly_chart(fig_line, width="stretch")

with col_area:
    fig_area = go.Figure()
    for col, name, colour in [
        ("medicare_advantage_beneficiaries", "Medicare Advantage", MA_COLOR),
        ("original_medicare_beneficiaries", "Original Medicare", OM_COLOR),
    ]:
        fig_area.add_trace(go.Scatter(
            x=national["report_date"],
            y=national[col],
            name=name,
            stackgroup="share",
            groupnorm="percent",
            line={"color": colour, "width": 0.5},
            hovertemplate="%{y:.1f}%",
        ))
    crossover = national[national["ma_penetration_rate"] >= 50].head(1)
    if not crossover.empty:
        when = crossover["report_date"].iloc[0]
        fig_area.add_vline(x=when, line_dash="dot", line_color=TOTAL_COLOR, opacity=0.6)
        fig_area.add_annotation(x=when, y=92, text=f"MA passes 50%<br>{when:%B %Y}", showarrow=False,
                                xanchor="right", xshift=-6, align="right", font={"color": TOTAL_COLOR})
    fig_area.update_layout(
        title="Share of beneficiaries (%)",
        hovermode="x unified",
        yaxis={"range": [0, 100], "ticksuffix": "%"},
        legend={"orientation": "h", "yanchor": "top", "y": -0.1, "xanchor": "center", "x": 0.5},
        margin={"t": 50, "b": 40, "l": 50, "r": 20},
        height=400,
    )
    st.plotly_chart(fig_area, width="stretch")

st.caption(
    "Monthly counts are beneficiaries enrolled in that month. Medicare Advantage includes other "
    "health plans (such as cost plans and PACE). Built with Airflow, dbt and Redshift Serverless; "
    "[source code](https://github.com/rdanielsstat/medicare-analytics)."
)
