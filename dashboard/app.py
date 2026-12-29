#!/usr/bin/env python3
"""Streamlit dashboard for measured air-quality data and pipeline status."""

import os
import sys
from datetime import datetime, timezone

import pandas as pd
import streamlit as st
from streamlit_autorefresh import st_autorefresh

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from database.connection import db

OPENAQ_LOCATION_ID = int(os.getenv("OPENAQ_LOCATION_ID", "3847229"))
OPENAQ_MAX_STALENESS_HOURS = float(
    os.getenv("OPENAQ_MAX_STALENESS_HOURS", "1")
)
POLLUTANT_COLUMNS = ["pm2_5", "pm10", "no2", "o3", "temperature", "humidity"]

st.set_page_config(
    page_title="Air Quality Monitoring – DataOps & MLOps",
    page_icon="🌍",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.title("🌍 Air Quality Monitoring – DataOps & MLOps")
st.caption(
    "OpenAQ measurements are real observations; freshness depends on the station's "
    "latest reported timestamp."
)
st_autorefresh(interval=60_000, key="openaq_dashboard_refresh")

source_sensor_id = f"OPENAQ_{OPENAQ_LOCATION_ID}"
source_records = db.get_recent_measurements(sensor_id=source_sensor_id, limit=1)
if not source_records:
    st.warning(
        f"No OpenAQ measurements have reached PostgreSQL for location "
        f"{OPENAQ_LOCATION_ID}. Start the producer or run the history backfill."
    )
else:
    source_latest = source_records[0]
    source_timestamp = datetime.fromisoformat(
        source_latest["timestamp"].replace("Z", "+00:00")
    )
    if source_timestamp.tzinfo is None:
        source_timestamp = source_timestamp.replace(tzinfo=timezone.utc)
    source_age_hours = max(
        0.0,
        (datetime.now(timezone.utc) - source_timestamp).total_seconds() / 3600,
    )
    if source_age_hours > OPENAQ_MAX_STALENESS_HOURS:
        st.warning(
            f"OpenAQ station data is stale: its newest measurement is "
            f"{source_age_hours:.1f} hours old. The dashboard does not treat "
            "old observations as real-time."
        )
    else:
        st.success(
            f"OpenAQ station data is fresh; newest measurement is "
            f"{source_age_hours:.1f} hours old."
        )

stations = [
    station
    for station in db.get_sensors()
    if station["sensor_id"] == source_sensor_id
]
st.sidebar.header("OpenAQ source")
st.sidebar.caption(
    f"Location {OPENAQ_LOCATION_ID} · simulator and generated readings are disabled."
)

measurements = db.get_recent_measurements(sensor_id=source_sensor_id, limit=100)
anomalies = db.get_anomalies(limit=100, sensor_id=source_sensor_id)
df_measurements = pd.DataFrame(measurements)
if not df_measurements.empty and "timestamp" in df_measurements.columns:
    df_measurements["timestamp"] = pd.to_datetime(df_measurements["timestamp"])
    df_measurements = df_measurements.sort_values("timestamp")

st.markdown("### Current environmental indicators")
metric_columns = st.columns(6)
latest = df_measurements.iloc[-1] if not df_measurements.empty else None
metric_details = [
    ("PM2.5", "pm2_5", "µg/m³", 50.0),
    ("PM10", "pm10", "µg/m³", 100.0),
    ("NO₂", "no2", "µg/m³", 200.0),
    ("O₃", "o3", "µg/m³", 180.0),
    ("Temperature", "temperature", "°C", None),
    ("Humidity", "humidity", "%", None),
]
for column, (label, field, unit, threshold) in zip(metric_columns, metric_details):
    if latest is None or pd.isna(latest.get(field)):
        column.metric(label, "Not reported")
        continue
    value = float(latest[field])
    delta = None
    if threshold is not None:
        delta = (
            f"{value - threshold:+.1f} vs alert reference"
        )
    column.metric(label, f"{value:.2f} {unit}", delta=delta)

if latest is not None:
    st.caption(
        f"Station: {latest['sensor_id']} · Source: {latest.get('source', 'unknown')} "
        f"· Measurement time: {latest['timestamp']}"
    )

tab1, tab2, tab3, tab4, tab5 = st.tabs(
    [
        "Time series",
        "Detected anomalies",
        "OpenAQ location",
        "Model status",
        "DataOps lineage",
    ]
)

with tab1:
    st.subheader("Measurements by parameter")
    if df_measurements.empty:
        st.info("No measurements are available for this station.")
    else:
        chart_groups = [
            ("Particulate matter", ["pm2_5", "pm10"]),
            ("Gaseous pollutants", ["no2", "o3"]),
            ("Weather", ["temperature", "humidity"]),
        ]
        for title, fields in chart_groups:
            available = [
                field
                for field in fields
                if field in df_measurements.columns
                and df_measurements[field].notna().any()
            ]
            if available:
                st.markdown(f"**{title}**")
                st.line_chart(
                    df_measurements.set_index("timestamp")[available]
                )
            else:
                st.info(f"No {title.lower()} values were reported by this station.")

with tab2:
    st.subheader("Detected anomaly events")
    if anomalies:
        anomaly_frame = pd.DataFrame(anomalies)
        visible_columns = [
            "id", "sensor_id", "timestamp", "anomaly_type", "severity",
            "value_observed", "threshold", "rule_triggered",
        ]
        st.dataframe(
            anomaly_frame[
                [column for column in visible_columns if column in anomaly_frame]
            ],
            use_container_width=True,
        )
    else:
        st.info("No anomaly events have been recorded.")

with tab3:
    st.subheader("Configured OpenAQ location")
    station_frame = pd.DataFrame(stations)
    if not station_frame.empty:
        station_frame = station_frame.dropna(subset=["lat", "lon"])
        if not station_frame.empty:
            st.map(station_frame, latitude="lat", longitude="lon")
            st.dataframe(station_frame, use_container_width=True)
    else:
        st.info("The configured OpenAQ location has not been registered yet.")

with tab4:
    st.subheader("OpenAQ model readiness")
    st.warning(
        "No classifier is used for OpenAQ observations. The bundled model was "
        "trained on generated data and has not been validated against reviewed "
        "OpenAQ labels, so its predictions are intentionally unavailable here."
    )

with tab5:
    st.subheader("Data catalog and lineage")
    catalog_entries = db.get_catalog_lineage(source_type="OpenAQ API")
    if catalog_entries:
        catalog_frame = pd.DataFrame(catalog_entries)
        if not catalog_frame.empty:
            st.dataframe(catalog_frame, use_container_width=True)
        else:
            st.info("OpenAQ lineage entries will appear after pipeline execution.")
    else:
        st.info("Lineage entries will appear after pipeline execution.")
