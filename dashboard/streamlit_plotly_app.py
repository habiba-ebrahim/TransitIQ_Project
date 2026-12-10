import os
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


REFRESH_SECONDS = 5


@st.cache_data(ttl=REFRESH_SECONDS)
def load_marts():
    city_df = pd.read_parquet(os.path.join(CACHE_DIR, "mart_city_transit_overview.parquet"))
    route_df = pd.read_parquet(os.path.join(CACHE_DIR, "mart_route_performance.parquet"))
    hourly_df = pd.read_parquet(os.path.join(CACHE_DIR, "mart_hourly_delay_trends.parquet"))
    return city_df, route_df, hourly_df


if st.sidebar.button("Refresh now"):
    st.cache_data.clear()

city_df, route_df, hourly_df = load_marts()
cities = ["All Cities"] + sorted(city_df["city_name"].dropna().unique().tolist())
selected_city = st.sidebar.selectbox("City Filter", cities)
st.sidebar.caption(f"Auto-refreshes every {REFRESH_SECONDS}s. Data freshness is bounded by the "
                   "Airflow micro-batch (every 2 minutes).")


@st.fragment(run_every=REFRESH_SECONDS)
def render():
    city_df, route_df, hourly_df = load_marts()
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


render()
