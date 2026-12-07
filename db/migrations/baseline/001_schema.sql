CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

CREATE TABLE IF NOT EXISTS platforms (
    platform_id smallint PRIMARY KEY,
    code text NOT NULL UNIQUE,
    name text NOT NULL,
    base_url text NOT NULL
);

CREATE TABLE IF NOT EXISTS organizations (
    org_id uuid PRIMARY KEY,
    name text NOT NULL,
    domain text NOT NULL UNIQUE,
    country text,
    created_at timestamptz NOT NULL DEFAULT now()
);

INSERT INTO platforms (platform_id, code, name, base_url) VALUES
    (1, 'devpost', 'Devpost', 'https://devpost.com'),
    (2, 'mlh', 'Major League Hacking', 'https://mlh.io'),
    (3, 'confs_tech', 'Confs.tech', 'https://confs.tech'),
    (4, 'meetup', 'Meetup', 'https://www.meetup.com'),
    (5, 'eventbrite', 'Eventbrite', 'https://www.eventbrite.com'),
    (6, 'luma', 'Luma', 'https://lu.ma'),
    (7, 'github', 'GitHub Community', 'https://github.com'),
    (8, 'gdg', 'Google Developer Groups', 'https://gdg.community.dev')
ON CONFLICT (platform_id) DO NOTHING;

CREATE TABLE IF NOT EXISTS events (
    event_id uuid NOT NULL,
    region_group text NOT NULL CHECK (region_group IN ('INTL', 'APAC_MENA')),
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
    CONSTRAINT events_dedup_key UNIQUE (region_group, event_id, fingerprint_hash)
);

CREATE TABLE IF NOT EXISTS event_tags (
    region_group text NOT NULL,
    event_id uuid NOT NULL,
    tag text NOT NULL,
    CONSTRAINT event_tags_pkey PRIMARY KEY (region_group, event_id, tag)
);

CREATE INDEX IF NOT EXISTS events_region_start_idx ON events (region_group, start_at);
CREATE INDEX IF NOT EXISTS events_title_trgm_idx ON events USING gin (title gin_trgm_ops);
CREATE INDEX IF NOT EXISTS events_extra_attributes_idx ON events USING gin (extra_attributes);
CREATE INDEX IF NOT EXISTS events_event_type_idx ON events (event_type, start_at);
CREATE INDEX IF NOT EXISTS event_tags_tag_idx ON event_tags (tag);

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
