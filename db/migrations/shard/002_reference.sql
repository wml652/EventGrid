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
