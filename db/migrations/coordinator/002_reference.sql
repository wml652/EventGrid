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

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'ref_pub') THEN
        CREATE PUBLICATION ref_pub FOR TABLE platforms, organizations;
    END IF;
END $$;
