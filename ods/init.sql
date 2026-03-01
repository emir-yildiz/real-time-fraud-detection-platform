CREATE TABLE IF NOT EXISTS fraud_stats_snapshots (
  timestamp_utc       TEXT PRIMARY KEY,
  total_processed     INTEGER NOT NULL,
  flagged_transactions INTEGER NOT NULL,
  total_amount        NUMERIC(18,2) NOT NULL,
  risk_distribution   JSONB NOT NULL,
  created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_fraud_stats_created_at
  ON fraud_stats_snapshots(created_at);