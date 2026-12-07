CREATE TABLE IF NOT EXISTS events (
    event_id uuid NOT NULL,
    region_group text NOT NULL,
    fingerprint_hash char(64) NOT NULL,
    title text NOT NULL,
    normalized_title text NOT NULL,
    description text,
    event_type text NOT NULL,
    platform_code text NOT NULL,
    org_id uuid,
    host_domain text NOT NULL,
    source_url text,
    country text,
    city text,
    is_online boolean NOT NULL DEFAULT false,
    start_at timestamptz NOT NULL,
    end_at timestamptz,
    extra_attributes jsonb NOT NULL DEFAULT '{}'::jsonb,
    merged_count integer NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT events_region_chk CHECK (region_group = '{{region}}'),
    CONSTRAINT events_dedup_key UNIQUE (region_group, event_id, fingerprint_hash)
) PARTITION BY HASH (event_id);

CREATE TABLE IF NOT EXISTS events_h0 PARTITION OF events FOR VALUES WITH (MODULUS 4, REMAINDER 0);
CREATE TABLE IF NOT EXISTS events_h1 PARTITION OF events FOR VALUES WITH (MODULUS 4, REMAINDER 1);
CREATE TABLE IF NOT EXISTS events_h2 PARTITION OF events FOR VALUES WITH (MODULUS 4, REMAINDER 2);
CREATE TABLE IF NOT EXISTS events_h3 PARTITION OF events FOR VALUES WITH (MODULUS 4, REMAINDER 3);

CREATE TABLE IF NOT EXISTS event_tags (
    region_group text NOT NULL,
    event_id uuid NOT NULL,
    tag text NOT NULL,
    CONSTRAINT event_tags_region_chk CHECK (region_group = '{{region}}'),
    CONSTRAINT event_tags_pkey PRIMARY KEY (region_group, event_id, tag)
) PARTITION BY HASH (event_id);

CREATE TABLE IF NOT EXISTS event_tags_h0 PARTITION OF event_tags FOR VALUES WITH (MODULUS 4, REMAINDER 0);
CREATE TABLE IF NOT EXISTS event_tags_h1 PARTITION OF event_tags FOR VALUES WITH (MODULUS 4, REMAINDER 1);
CREATE TABLE IF NOT EXISTS event_tags_h2 PARTITION OF event_tags FOR VALUES WITH (MODULUS 4, REMAINDER 2);
CREATE TABLE IF NOT EXISTS event_tags_h3 PARTITION OF event_tags FOR VALUES WITH (MODULUS 4, REMAINDER 3);
