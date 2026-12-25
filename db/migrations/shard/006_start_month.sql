ALTER TABLE events
    ADD COLUMN IF NOT EXISTS start_month date
    GENERATED ALWAYS AS ((date_trunc('month', start_at AT TIME ZONE 'UTC'))::date) STORED;
