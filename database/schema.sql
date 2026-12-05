CREATE TABLE IF NOT EXISTS sensors (
    sensor_id VARCHAR(50) PRIMARY KEY,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    status VARCHAR(20) DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS measurements (
    id SERIAL PRIMARY KEY,
    sensor_id VARCHAR(50) REFERENCES sensors(sensor_id),
    recorded_at TIMESTAMP WITH TIME ZONE NOT NULL,
    pm2_5 DOUBLE PRECISION,
    pm10 DOUBLE PRECISION,
    no2 DOUBLE PRECISION,
    o3 DOUBLE PRECISION,
    temperature DOUBLE PRECISION,
    humidity DOUBLE PRECISION,
    is_anomaly BOOLEAN DEFAULT FALSE,
    ingested_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS anomalies (
    id SERIAL PRIMARY KEY,
    sensor_id VARCHAR(50) REFERENCES sensors(sensor_id),
    recorded_at TIMESTAMP WITH TIME ZONE NOT NULL,
    pollutant VARCHAR(20) NOT NULL,
    observed_value DOUBLE PRECISION NOT NULL,
    threshold_value DOUBLE PRECISION NOT NULL,
    detection_source VARCHAR(30) NOT NULL,
    severity VARCHAR(20) DEFAULT 'warning',
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS data_catalog_lineage (
    id SERIAL PRIMARY KEY,
    source_name VARCHAR(100) NOT NULL,
    target_table VARCHAR(100) NOT NULL,
    transformation_step VARCHAR(255) NOT NULL,
    completeness_pct DOUBLE PRECISION,
    last_updated TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

INSERT INTO sensors (sensor_id, latitude, longitude, status) VALUES
    ('CAP_001', 48.8566, 2.3522, 'active'),
    ('CAP_002', 30.4278, -9.5981, 'active'),
    ('CAP_003', 33.5731, -7.5898, 'active')
ON CONFLICT (sensor_id) DO NOTHING;
