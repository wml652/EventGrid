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
    updated_at timestamptz NOT NULL DEFAULT now()
) PARTITION BY LIST (region_group);

CREATE FOREIGN TABLE IF NOT EXISTS events_intl
    PARTITION OF events FOR VALUES IN ('INTL')
    SERVER shard_intl OPTIONS (schema_name 'public', table_name 'events');

CREATE FOREIGN TABLE IF NOT EXISTS events_apac_mena
    PARTITION OF events FOR VALUES IN ('APAC_MENA')
    SERVER shard_apac_mena OPTIONS (schema_name 'public', table_name 'events');

CREATE TABLE IF NOT EXISTS event_tags (
    region_group text NOT NULL,
    event_id uuid NOT NULL,
    tag text NOT NULL
) PARTITION BY LIST (region_group);

CREATE FOREIGN TABLE IF NOT EXISTS event_tags_intl
    PARTITION OF event_tags FOR VALUES IN ('INTL')
    SERVER shard_intl OPTIONS (schema_name 'public', table_name 'event_tags');

CREATE FOREIGN TABLE IF NOT EXISTS event_tags_apac_mena
    PARTITION OF event_tags FOR VALUES IN ('APAC_MENA')
    SERVER shard_apac_mena OPTIONS (schema_name 'public', table_name 'event_tags');
