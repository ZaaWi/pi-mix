BEGIN;

CREATE TABLE IF NOT EXISTS cudy_cycles (
  id TEXT PRIMARY KEY,
  label TEXT NOT NULL,
  start_ts BIGINT NOT NULL CHECK (start_ts > 0),
  end_ts BIGINT CHECK (end_ts > start_ts),
  cap_gb NUMERIC(20,9) NOT NULL CHECK (cap_gb > 0 AND cap_gb <= 9223372036.854775807),
  night_enabled BOOLEAN NOT NULL DEFAULT FALSE,
  night_start_hour SMALLINT NOT NULL DEFAULT 0 CHECK (night_start_hour BETWEEN 0 AND 23),
  night_start_minute SMALLINT NOT NULL DEFAULT 0 CHECK (night_start_minute BETWEEN 0 AND 59),
  night_end_hour SMALLINT NOT NULL DEFAULT 0 CHECK (night_end_hour BETWEEN 0 AND 23),
  night_end_minute SMALLINT NOT NULL DEFAULT 0 CHECK (night_end_minute BETWEEN 0 AND 59),
  night_discount_pct SMALLINT NOT NULL DEFAULT 100 CHECK (night_discount_pct BETWEEN 0 AND 100),
  notes TEXT NOT NULL DEFAULT '',
  details JSONB NOT NULL DEFAULT '{}',
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  CHECK (NOT night_enabled OR (night_start_hour, night_start_minute) <> (night_end_hour, night_end_minute)),
  EXCLUDE USING gist (int8range(start_ts, end_ts, '[)') WITH &&)
);

CREATE TABLE IF NOT EXISTS cudy_cycle_ledger (
  singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
  version BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0)
);

INSERT INTO cudy_cycle_ledger (singleton) VALUES (TRUE) ON CONFLICT DO NOTHING;
ALTER TABLE cudy_cycles OWNER TO pi_mix_writer;
ALTER TABLE cudy_cycle_ledger OWNER TO pi_mix_writer;

COMMIT;
