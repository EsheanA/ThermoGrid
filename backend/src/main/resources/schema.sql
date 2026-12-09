CREATE TABLE IF NOT EXISTS telemetry (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id UUID NOT NULL,
    device_id VARCHAR(64) NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    indoor_celsius DOUBLE PRECISION NOT NULL,
    target_celsius DOUBLE PRECISION NOT NULL,
    humidity_percent DOUBLE PRECISION NOT NULL,
    hvac_state VARCHAR(8) NOT NULL,
    estimated_energy_wh DOUBLE PRECISION NOT NULL
);
