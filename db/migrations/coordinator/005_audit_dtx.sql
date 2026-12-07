CREATE TABLE IF NOT EXISTS scrape_audit_logs (
    audit_id bigserial PRIMARY KEY,
    target_domain text NOT NULL,
    records_fetched integer NOT NULL,
    duplicates_merged integer NOT NULL,
    shard_routing_ms numeric(12, 3) NOT NULL,
    rows_intl integer NOT NULL DEFAULT 0,
    rows_apac_mena integer NOT NULL DEFAULT 0,
    status text NOT NULL DEFAULT 'ok',
    error text,
    executed_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS scrape_audit_logs_executed_at_idx ON scrape_audit_logs (executed_at DESC);

CREATE TABLE IF NOT EXISTS dtx_log (
    gid text PRIMARY KEY,
    event_id uuid NOT NULL,
    from_region text NOT NULL,
    to_region text NOT NULL,
    decision text NOT NULL CHECK (decision IN ('pending', 'commit', 'abort')),
    participants text[] NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    decided_at timestamptz,
    resolved_at timestamptz
);
