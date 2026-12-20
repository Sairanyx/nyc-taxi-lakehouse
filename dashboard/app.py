"""
Streamlit dashboard for exploring NYC Yellow Taxi 2025 trip data.
"""

import sys
import os
import duckdb
import streamlit as st
import pandas as pd

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from config.settings import MINIO_ENDPOINT, MINIO_ACCESS, MINIO_SECRET, GOLD_PATH_DUCKDB

def get_duckdb():
    """Creates a DuckDB connection configured to read from MinIO."""
    con = duckdb.connect()
    con.execute(f"""
        SET s3_endpoint='{MINIO_ENDPOINT.replace("http://", "")}';
        SET s3_access_key_id='{MINIO_ACCESS}';
        SET s3_secret_access_key='{MINIO_SECRET}';
        SET s3_use_ssl=false;
        SET s3_url_style='path';
    """)
    return con

# Chart color

TAXI_YELLOW = "#F7B731"

# Page configurations

st.set_page_config(
    page_title="NYC Taxi Dashboard",
    page_icon="🚕",
    layout="wide"
)

st.title("🚕 NYC Taxi Lakehouse Dashboard")
st.markdown("NYC Yellow Taxi 2025 - Overview")

con = get_duckdb()

# Monthly averages

st.header("Monthly Averages")

df_duration = con.execute(f"""
    SELECT month, avg_duration_min
    FROM read_parquet('{GOLD_PATH_DUCKDB}/avg_duration/*.parquet')
    ORDER BY month
""").df()

df_distance = con.execute(f"""
    SELECT month, avg_distance
    FROM read_parquet('{GOLD_PATH_DUCKDB}/avg_distance/*.parquet')
    ORDER BY month
""").df()

df_passengers = con.execute(f"""
    SELECT month, avg_passenger_count
    FROM read_parquet('{GOLD_PATH_DUCKDB}/avg_passengers/*.parquet')
    ORDER BY month
""").df()

col1, col2, col3 = st.columns(3)
with col1:
    st.subheader("Avg Duration (min)")
    st.line_chart(df_duration.set_index("month"), color=TAXI_YELLOW)
with col2:
    st.subheader("Avg Distance (miles)")
    st.line_chart(df_distance.set_index("month"), color=TAXI_YELLOW)
with col3:
    st.subheader("Avg Passengers")
    st.line_chart(df_passengers.set_index("month"), color=TAXI_YELLOW)

# Ride demand by hour

st.header("Ride Demand by Hour")

df_hourly = con.execute(f"""
    SELECT hour, ride_count
    FROM read_parquet('{GOLD_PATH_DUCKDB}/hourly_demand/*.parquet')
    ORDER BY hour
""").df()

st.bar_chart(df_hourly.set_index("hour"), color=TAXI_YELLOW)

# Ride demand by borough

st.header("Ride Demand by Borough")

df_borough = con.execute(f"""
    SELECT Borough, ride_count
    FROM read_parquet('{GOLD_PATH_DUCKDB}/demand_by_borough/*.parquet')
    ORDER BY ride_count DESC
""").df()

st.bar_chart(df_borough.set_index("Borough"), color=TAXI_YELLOW)

# Most popular routes

st.header("Most Popular Routes")

df_routes = con.execute(f"""
    SELECT Borough, DO_Borough, ride_count
    FROM read_parquet('{GOLD_PATH_DUCKDB}/popular_routes/*.parquet')
    ORDER BY ride_count DESC
    LIMIT 20
""").df()

df_routes.columns = ["From", "To", "Ride Count"]
st.dataframe(df_routes, use_container_width=True)