CREATE INDEX IF NOT EXISTS events_region_start_idx ON events (region_group, start_at);
CREATE INDEX IF NOT EXISTS events_title_trgm_idx ON events USING gin (title gin_trgm_ops);
CREATE INDEX IF NOT EXISTS events_extra_attributes_idx ON events USING gin (extra_attributes);
CREATE INDEX IF NOT EXISTS events_event_type_idx ON events (event_type, start_at);
CREATE INDEX IF NOT EXISTS event_tags_tag_idx ON event_tags (tag);
