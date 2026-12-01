import os
from datetime import datetime, timedelta
import pandas as pd
import pyodbc
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

DBT_DIR = "/opt/airflow/transitiq_dbt"
CACHE_DIR = "/opt/airflow/data/analytics_cache"
DASHBOARD_DIR = "/opt/airflow/dashboard"
DASHBOARD_FILE = os.path.join(DASHBOARD_DIR, "streamlit_plotly_app.py")


def get_sqlserver_conn():
    conn_str = (
        "DRIVER={ODBC Driver 18 for SQL Server};"
        f"SERVER={os.getenv('DB_HOST', 'host.docker.internal')},1433;"
        "DATABASE=TransitIQ;"
        f"UID={os.getenv('DB_USER', 'airflow_user')};"
        f"PWD={os.getenv('DB_PASSWORD')};"
        "TrustServerCertificate=yes;"
    )
    return pyodbc.connect(conn_str, autocommit=True, timeout=30)


def get_table_columns(cur, schema_name: str, table_name: str) -> set[str]:
    cur.execute(
        """
        SELECT COLUMN_NAME
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?;
        """,
        (schema_name, table_name),
    )
    return {row[0].lower() for row in cur.fetchall()}


def guard_agg_schema():
    """Drops dwh.agg_trip_delay_hourly only if agg_key is missing so dbt incremental merge succeeds."""
    conn = get_sqlserver_conn()
    cur = conn.cursor()
    cols = get_table_columns(cur, "dwh", "agg_trip_delay_hourly")
    if cols and "agg_key" not in cols:
        cur.execute("DROP TABLE dwh.agg_trip_delay_hourly;")
        print("Dropped non-dbt dwh.agg_trip_delay_hourly (missing agg_key) so dbt can recreate it.")
    conn.close()


def refresh_bi_marts():
    """Refreshes pre-aggregated SQL Server marts using fast pre-grouped CTEs."""
    conn = get_sqlserver_conn()
    cur = conn.cursor()

    fact_trips_cols = get_table_columns(cur, "dwh", "fact_trips")
    dim_route_cols = get_table_columns(cur, "dwh", "dim_route")

    stop_count_expr = (
        "ROUND(AVG(CAST(ft.stop_count AS FLOAT)), 1) AS avg_stops_per_trip,"
        if "stop_count" in fact_trips_cols
        else "CAST(NULL AS FLOAT) AS avg_stops_per_trip,"
    )
    duration_col = next(
        (c for c in ("trip_duration_minutes", "duration_minutes", "duration_seconds") if c in fact_trips_cols),
        None,
    )
    if duration_col == "duration_seconds":
        duration_expr = "ROUND(AVG(CAST(ft.duration_seconds AS FLOAT)) / 60.0, 1) AS avg_trip_duration_min,"
    elif duration_col:
        duration_expr = f"ROUND(AVG(CAST(ft.{duration_col} AS FLOAT)), 1) AS avg_trip_duration_min,"
    else:
        duration_expr = "CAST(NULL AS FLOAT) AS avg_trip_duration_min,"

    route_type_expr = "r.route_type," if "route_type" in dim_route_cols else "CAST(NULL AS VARCHAR(50)) AS route_type,"

    sql = f"""
    -- 1. City-Level Transit & Delay Overview
    IF OBJECT_ID('dwh.mart_city_transit_overview', 'U') IS NOT NULL
        DROP TABLE dwh.mart_city_transit_overview;

    WITH route_counts AS (
        SELECT city_key, COUNT(*) AS total_routes FROM dwh.dim_route GROUP BY city_key
    ),
    stop_counts AS (
        SELECT city_key, COUNT(*) AS total_stops FROM dwh.dim_stop GROUP BY city_key
    ),
    trip_counts AS (
        SELECT city_key, COUNT(*) AS total_scheduled_trips FROM dwh.dim_trip GROUP BY city_key
    ),
    city_delays AS (
        SELECT
            city_key,
            SUM(events) AS total_stream_events,
            SUM(skipped_stops) AS total_skipped_stops,
            AVG(CAST(avg_delay_seconds AS FLOAT)) AS avg_delay_sec,
            MAX(max_delay_seconds) AS peak_delay_sec,
            AVG(CAST(pct_late_over_5min AS FLOAT)) AS avg_pct_late_over_5min
        FROM dwh.agg_trip_delay_hourly
        GROUP BY city_key
    )
    SELECT
        c.city_key,
        c.city_name,
        COALESCE(rc.total_routes, 0) AS total_routes,
        COALESCE(sc.total_stops, 0) AS total_stops,
        COALESCE(tc.total_scheduled_trips, 0) AS total_scheduled_trips,
        COALESCE(cd.total_stream_events, 0) AS total_stream_events,
        COALESCE(cd.total_skipped_stops, 0) AS total_skipped_stops,
        ROUND(COALESCE(cd.avg_delay_sec, 0), 2) AS avg_delay_seconds,
        COALESCE(cd.peak_delay_sec, 0) AS max_delay_seconds,
        ROUND(COALESCE(cd.avg_pct_late_over_5min, 0), 2) AS avg_pct_late_over_5min,
        GETUTCDATE() AS refreshed_at_utc
    INTO dwh.mart_city_transit_overview
    FROM dwh.dim_city c
    LEFT JOIN route_counts rc ON rc.city_key = c.city_key
    LEFT JOIN stop_counts sc ON sc.city_key = c.city_key
    LEFT JOIN trip_counts tc ON tc.city_key = c.city_key
    LEFT JOIN city_delays cd ON cd.city_key = c.city_key;

    -- 2. Route-Level Schedule & Delay Performance
    IF OBJECT_ID('dwh.mart_route_performance', 'U') IS NOT NULL
        DROP TABLE dwh.mart_route_performance;

    WITH route_trip_stats AS (
        SELECT
            city_key,
            route_key,
            COUNT(*) AS scheduled_trip_count,
            {stop_count_expr}
            {duration_expr}
            1 AS _dummy
        FROM dwh.fact_trips ft
        GROUP BY city_key, route_key
    ),
    route_delays AS (
        SELECT
            route_key,
            SUM(events) AS stream_events,
            SUM(skipped_stops) AS skipped_stops,
            AVG(CAST(avg_delay_seconds AS FLOAT)) AS avg_delay_sec,
            MAX(max_delay_seconds) AS max_delay_sec,
            AVG(CAST(pct_late_over_5min AS FLOAT)) AS pct_late_over_5min
        FROM dwh.agg_trip_delay_hourly
        GROUP BY route_key
    )
    SELECT
        c.city_name,
        r.route_key,
        r.route_short_name,
        r.route_long_name,
        {route_type_expr}
        rts.scheduled_trip_count,
        rts.avg_stops_per_trip,
        rts.avg_trip_duration_min,
        COALESCE(rd.stream_events, 0) AS stream_events,
        COALESCE(rd.skipped_stops, 0) AS skipped_stops,
        ROUND(COALESCE(rd.avg_delay_sec, 0), 2) AS avg_delay_seconds,
        COALESCE(rd.max_delay_sec, 0) AS max_delay_seconds,
        ROUND(COALESCE(rd.pct_late_over_5min, 0), 2) AS pct_late_over_5min,
        GETUTCDATE() AS refreshed_at_utc
    INTO dwh.mart_route_performance
    FROM route_trip_stats rts
    JOIN dwh.dim_route r ON r.route_key = rts.route_key
    JOIN dwh.dim_city c ON c.city_key = rts.city_key
    LEFT JOIN route_delays rd ON rd.route_key = r.route_key;

    -- 3. Hourly Delay Trend Mart
    IF OBJECT_ID('dwh.mart_hourly_delay_trends', 'U') IS NOT NULL
        DROP TABLE dwh.mart_hourly_delay_trends;

    SELECT
        c.city_name,
        r.route_short_name,
        r.route_long_name,
        a.event_hour,
        a.events,
        a.skipped_stops,
        a.avg_delay_seconds,
        a.max_delay_seconds,
        a.pct_late_over_5min,
        GETUTCDATE() AS refreshed_at_utc
    INTO dwh.mart_hourly_delay_trends
    FROM dwh.agg_trip_delay_hourly a
    JOIN dwh.dim_city c ON c.city_key = a.city_key
    LEFT JOIN dwh.dim_route r ON r.route_key = a.route_key;
    """
    cur.execute(sql)
    conn.close()
    print("BI marts refreshed successfully.")


def export_parquet_cache():
    """Exports Parquet snapshots to data/analytics_cache for fast Streamlit + Plotly rendering."""
    os.makedirs(CACHE_DIR, exist_ok=True)
    conn = get_sqlserver_conn()

    marts = [
        "dwh.mart_city_transit_overview",
        "dwh.mart_route_performance",
        "dwh.mart_hourly_delay_trends",
    ]
    for tbl in marts:
        df = pd.read_sql(f"SELECT * FROM {tbl}", conn)
        name = tbl.split(".")[1]
        out_path = os.path.join(CACHE_DIR, f"{name}.parquet")
        df.to_parquet(out_path, index=False)
        print(f"Exported {len(df)} rows -> {out_path}")

    conn.close()


def generate_streamlit_plotly_app():
    """Generates/updates the Streamlit + Plotly dashboard script in D:\\TransitIQ\\dashboard."""
    os.makedirs(DASHBOARD_DIR, exist_ok=True)

    app_code = '''import os
import pandas as pd
import plotly.express as px
import streamlit as st

st.set_page_config(
    page_title="TransitIQ | Multi-City Transit & Delay Analytics",
    page_icon="🚆",
    layout="wide",
)

st.title("TransitIQ Multi-City Operations & Real-Time Delay Dashboard")
st.caption("Powered by Apache Airflow, Kafka, dbt, SQL Server DWH, Streamlit & Plotly")

CACHE_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "analytics_cache")


@st.cache_data(ttl=60)
def load_marts():
    city_df = pd.read_parquet(os.path.join(CACHE_DIR, "mart_city_transit_overview.parquet"))
    route_df = pd.read_parquet(os.path.join(CACHE_DIR, "mart_route_performance.parquet"))
    hourly_df = pd.read_parquet(os.path.join(CACHE_DIR, "mart_hourly_delay_trends.parquet"))
    return city_df, route_df, hourly_df


if st.sidebar.button("Refresh Cache"):
    st.cache_data.clear()

city_df, route_df, hourly_df = load_marts()

cities = ["All Cities"] + sorted(city_df["city_name"].dropna().unique().tolist())
selected_city = st.sidebar.selectbox("City Filter", cities)

if selected_city != "All Cities":
    city_view = city_df[city_df["city_name"] == selected_city]
    route_view = route_df[route_df["city_name"] == selected_city]
    hourly_view = hourly_df[hourly_df["city_name"] == selected_city]
else:
    city_view, route_view, hourly_view = city_df, route_df, hourly_df

# KPI Row
k1, k2, k3, k4, k5 = st.columns(5)
k1.metric("Total Routes", f"{int(city_view['total_routes'].sum()):,}")
k2.metric("Total Stops", f"{int(city_view['total_stops'].sum()):,}")
k3.metric("Scheduled Trips", f"{int(city_view['total_scheduled_trips'].sum()):,}")
k4.metric("Live Stream Events", f"{int(city_view['total_stream_events'].sum()):,}")
k5.metric("Avg Delay (Sec)", f"{city_view['avg_delay_seconds'].mean():.1f} s")

st.divider()

# Row 1: City Comparison & Hourly Delay Trend (Plotly)
col1, col2 = st.columns(2)

with col1:
    st.subheader("City Network Scale vs. Live Events")
    fig_city = px.bar(
        city_view.sort_values("total_scheduled_trips", ascending=False),
        x="city_name",
        y=["total_scheduled_trips", "total_stream_events"],
        barmode="group",
        labels={"value": "Count", "city_name": "City", "variable": "Metric"},
        template="plotly_dark",
    )
    st.plotly_chart(fig_city, width="stretch")

with col2:
    st.subheader("Hourly Average Delay Trend (Seconds)")
    if not hourly_view.empty:
        trend = (
            hourly_view.groupby(["event_hour", "city_name"], as_index=False)["avg_delay_seconds"]
            .mean()
            .sort_values("event_hour")
        )
        fig_hourly = px.line(
            trend,
            x="event_hour",
            y="avg_delay_seconds",
            color="city_name",
            markers=True,
            labels={"event_hour": "Hour", "avg_delay_seconds": "Avg Delay (s)", "city_name": "City"},
            template="plotly_dark",
        )
        st.plotly_chart(fig_hourly, width="stretch")
    else:
        st.info("No hourly delay events recorded for this selection yet.")

# Row 2: Top Delayed Routes & Delay vs. Late % Scatter (Plotly)
col3, col4 = st.columns(2)

with col3:
    st.subheader("Top 15 Active Routes by Average Delay")
    top_routes = route_view.sort_values(["stream_events", "avg_delay_seconds"], ascending=False).head(15)
    fig_routes = px.bar(
        top_routes,
        x="avg_delay_seconds",
        y="route_short_name",
        color="city_name",
        orientation="h",
        hover_data=["route_long_name", "stream_events", "pct_late_over_5min"],
        labels={"avg_delay_seconds": "Avg Delay (s)", "route_short_name": "Route", "city_name": "City"},
        template="plotly_dark",
    )
    fig_routes.update_layout(yaxis={"categoryorder": "total ascending"})
    st.plotly_chart(fig_routes, width="stretch")

with col4:
    st.subheader("Route Delay Severity vs. Late >5 Min (%)")
    active_routes = route_view[route_view["stream_events"] > 0]
    if not active_routes.empty:
        fig_scatter = px.scatter(
            active_routes,
            x="avg_delay_seconds",
            y="pct_late_over_5min",
            size="stream_events",
            color="city_name",
            hover_name="route_short_name",
            labels={
                "avg_delay_seconds": "Avg Delay (s)",
                "pct_late_over_5min": "Late >5 Min (%)",
                "city_name": "City",
            },
            template="plotly_dark",
        )
        st.plotly_chart(fig_scatter, width="stretch")
    else:
        st.info("Run a streaming micro-batch to populate route delay scatter metrics.")

# Row 3: Interactive Route Performance Table
st.subheader("Route Performance Breakdown")
st.dataframe(
    route_view.sort_values(["stream_events", "scheduled_trip_count"], ascending=False),
    width="stretch",
)
'''
    with open(DASHBOARD_FILE, "w", encoding="utf-8") as f:
        f.write(app_code)

    print(f"Generated Streamlit + Plotly dashboard at {DASHBOARD_FILE}")


with DAG(
    dag_id="transitiq_streamlit_plotly_dashboard",
    description="Refreshes BI marts, exports Parquet snapshots, and builds the Streamlit + Plotly dashboard app",
    start_date=datetime(2026, 11, 28),
    schedule="*/2 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "hany",
        "retry_delay": timedelta(minutes=2),
    },
    tags=["transitiq", "streamlit", "plotly", "dashboard"],
) as dag:

    verify_schema = PythonOperator(
        task_id="guard_agg_schema",
        python_callable=guard_agg_schema,
    )

    dbt_refresh_hourly = BashOperator(
        task_id="dbt_run_agg_trip_delay_hourly",
        bash_command=f"cd {DBT_DIR} && dbt run --target docker --select agg_trip_delay_hourly",
    )

    build_marts = PythonOperator(
        task_id="refresh_bi_marts",
        python_callable=refresh_bi_marts,
    )

    export_cache = PythonOperator(
        task_id="export_parquet_cache",
        python_callable=export_parquet_cache,
    )

    build_streamlit_app = PythonOperator(
        task_id="generate_streamlit_plotly_app",
        python_callable=generate_streamlit_plotly_app,
    )

    verify_schema >> dbt_refresh_hourly >> build_marts >> export_cache >> build_streamlit_app