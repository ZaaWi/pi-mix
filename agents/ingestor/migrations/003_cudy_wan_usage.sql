BEGIN;

CREATE TABLE IF NOT EXISTS cudy_wan_usage_hourly (
  hour_ts BIGINT PRIMARY KEY,
  rx_bytes BIGINT NOT NULL CHECK (rx_bytes >= 0),
  tx_bytes BIGINT NOT NULL CHECK (tx_bytes >= 0),
  total_bytes BIGINT GENERATED ALWAYS AS (rx_bytes + tx_bytes) STORED,
  sample_count INTEGER NOT NULL,
  reset_count INTEGER NOT NULL,
  firmware_total_delta_bytes BIGINT,
  details JSONB NOT NULL
);

ALTER TABLE cudy_wan_usage_hourly OWNER TO pi_mix_writer;

COMMIT;
