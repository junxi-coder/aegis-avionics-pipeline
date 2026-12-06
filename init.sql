CREATE TABLE IF NOT EXISTS flight_telemetry (
    id SERIAL PRIMARY KEY,
    aircraft_id VARCHAR(20),
    mach DOUBLE PRECISION,
    altitude_ft DOUBLE PRECISION,
    egt_celsius DOUBLE PRECISION,
    lat DOUBLE PRECISION,
    lon DOUBLE PRECISION,
    event_ts DOUBLE PRECISION,
    recorded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS ew_alerts (
    id SERIAL PRIMARY KEY,
    aircraft_id VARCHAR(20),
    threat_type VARCHAR(50),
    severity VARCHAR(20),
    details TEXT,
    detected_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
