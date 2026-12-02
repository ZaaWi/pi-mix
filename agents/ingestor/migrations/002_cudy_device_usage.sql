BEGIN;

CREATE TABLE IF NOT EXISTS cudy_device_usage_hourly (
  bucket_ts BIGINT NOT NULL,
  mac TEXT NOT NULL,
  hostname TEXT NOT NULL DEFAULT '',
  conn_type TEXT NOT NULL DEFAULT '',
  raw_bytes BIGINT NOT NULL DEFAULT 0,
  reconciled_bytes BIGINT NOT NULL DEFAULT 0,
  wan_bytes BIGINT NOT NULL DEFAULT 0,
  sample_count INTEGER NOT NULL DEFAULT 0,
  inserted_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (bucket_ts, mac)
);

ALTER TABLE cudy_device_usage_hourly OWNER TO pi_mix_writer;

CREATE INDEX IF NOT EXISTS idx_cudy_device_usage_mac_bucket
  ON cudy_device_usage_hourly (mac, bucket_ts);

COMMIT;
