#!/usr/bin/env python3
"""Streamlit dashboard for measured air-quality data and pipeline status."""

import os
import sys
from datetime import datetime, timezone

import pandas as pd
import streamlit as st

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from database.connection import db
from ingestion.sensor_generator import AirQualitySensorGenerator
from ml.predict import predictor
from processing.anomaly_rules import AnomalyRulesEngine

OPENAQ_LOCATION_ID = int(os.getenv("OPENAQ_LOCATION_ID", "3847229"))
OPENAQ_MAX_STALENESS_HOURS = float(
    os.getenv("OPENAQ_MAX_STALENESS_HOURS", "24")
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

stations = db.get_sensors()
station_ids = [station["sensor_id"] for station in stations]
if source_sensor_id not in station_ids:
    station_ids.append(source_sensor_id)
selection_options = ["ALL"] + sorted(station_ids)
default_station = (
    source_sensor_id
    if os.getenv("DATA_SOURCE", "openaq").lower() == "openaq"
    else "ALL"
)
default_index = (
    selection_options.index(default_station)
    if default_station in selection_options
    else 0
)

st.sidebar.header("Station & demonstration controls")
selected_station_id = st.sidebar.selectbox(
    "Monitoring station:",
    options=selection_options,
    index=default_index,
)

st.sidebar.markdown("---")
st.sidebar.subheader("Explicit simulator demonstration")
st.sidebar.caption(
    "These buttons create synthetic records and are separate from OpenAQ data."
)
col_sim1, col_sim2 = st.sidebar.columns(2)
with col_sim1:
    if st.button("Generate normal"):
        reading = AirQualitySensorGenerator().generate_single_reading(
            force_anomaly=False
        )
        reading["source"] = "simulator"
        measurement_id = db.save_measurement(reading)
        st.sidebar.success(f"Generated simulator record #{measurement_id}")
with col_sim2:
    if st.button("Inject anomaly"):
        reading = AirQualitySensorGenerator().generate_single_reading(
            force_anomaly=True
        )
        reading["source"] = "simulator"
        measurement_id = db.save_measurement(reading)
        detected = AnomalyRulesEngine().evaluate(reading)
        for anomaly in detected:
            db.save_anomaly(anomaly, measurement_id=measurement_id)
        st.sidebar.error(f"Injected {len(detected)} simulator anomalies.")

measurements = db.get_recent_measurements(
    sensor_id=None if selected_station_id == "ALL" else selected_station_id,
    limit=100,
)
anomalies = db.get_anomalies(limit=50)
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
        "Sensor map",
        "MLOps demonstration",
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
    st.subheader("Registered sensor locations")
    station_frame = pd.DataFrame(stations)
    if not station_frame.empty:
        station_frame["data_source"] = station_frame["sensor_id"].apply(
            lambda sensor_id: (
                "OpenAQ"
                if str(sensor_id).startswith("OPENAQ_")
                else "Simulator/demo station"
            )
        )
        station_frame = station_frame.dropna(subset=["lat", "lon"])
        if not station_frame.empty:
            st.caption(
                "CAP stations are configured simulator/demo locations; OpenAQ "
                "stations are labeled separately."
            )
            st.map(station_frame, latitude="lat", longitude="lon")
        st.dataframe(station_frame, use_container_width=True)
    else:
        st.info("No sensor locations have been registered.")

with tab4:
    st.subheader("Synthetic classifier demonstration")
    st.warning(
        "The bundled classifier was trained on generated demonstration data, "
        "not on OpenAQ observations. Its predictions are not production "
        "assessments of the OpenAQ station."
    )
    st.markdown("Enter a complete synthetic record to exercise the demo model.")
    p_col1, p_col2 = st.columns(2)
    with p_col1:
        test_pm25 = st.slider("PM2.5 (µg/m³)", 0.0, 200.0, 18.0)
        test_pm10 = st.slider("PM10 (µg/m³)", 0.0, 300.0, 35.0)
        test_no2 = st.slider("NO₂ (µg/m³)", 0.0, 300.0, 42.0)
    with p_col2:
        test_o3 = st.slider("O₃ (µg/m³)", 0.0, 250.0, 45.0)
        test_temperature = st.slider("Temperature (°C)", -10.0, 45.0, 21.0)
        test_humidity = st.slider("Humidity (%)", 10.0, 100.0, 65.0)

    if st.button("Run synthetic demo inference"):
        telemetry = {
            "sensor_id": "TEST_STATION",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "location": {"lat": 48.8566, "lon": 2.3522},
            "measurements": {
                "pm2_5": test_pm25,
                "pm10": test_pm10,
                "no2": test_no2,
                "o3": test_o3,
                "temperature": test_temperature,
                "humidity": test_humidity,
            },
            "status": "active",
        }
        prediction = predictor.predict_single(telemetry)
        if prediction["is_anomaly"]:
            st.error(
                f"Demo model flagged an anomaly "
                f"(probability {prediction['anomaly_probability'] * 100:.1f}%)."
            )
        else:
            st.success(
                f"Demo model classified the input as normal "
                f"(anomaly probability {prediction['anomaly_probability'] * 100:.1f}%)."
            )
        st.json(prediction)

with tab5:
    st.subheader("Data catalog and lineage")
    catalog_entries = db.get_catalog_lineage()
    if catalog_entries:
        st.dataframe(pd.DataFrame(catalog_entries), use_container_width=True)
    else:
        st.info("Lineage entries will appear after pipeline execution.")
