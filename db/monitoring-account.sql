-- The account that measures the local database: statistics only, no price history and no writing.
-- scripts/monitoring.sh runs this every time, because existing databases lack the account.
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'monitoring') THEN
    CREATE ROLE monitoring LOGIN PASSWORD 'local-monitoring' CONNECTION LIMIT 5;
  END IF;
END $$;
GRANT pg_monitor TO monitoring;
