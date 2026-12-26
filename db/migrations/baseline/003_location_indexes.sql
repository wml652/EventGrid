CREATE INDEX IF NOT EXISTS events_city_lower_idx ON events (lower(city));
CREATE INDEX IF NOT EXISTS events_country_lower_idx ON events (lower(country));
