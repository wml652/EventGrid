from __future__ import annotations

from collections import Counter

from src.scraper.etl import prepare
from src.scraper.generator import generate_events


def test_generator_is_deterministic() -> None:
    first = [e.model_dump() for e in generate_events(500, seed=11)]
    second = [e.model_dump() for e in generate_events(500, seed=11)]
    assert first == second
    assert first != [e.model_dump() for e in generate_events(500, seed=12)]


def test_generator_produces_25k_varied_events_with_planted_duplicates() -> None:
    events = generate_events(25_000, seed=42)
    assert len(events) == 25_000
    canonical = prepare(events)
    regions = Counter(e.region_group for e in canonical)
    assert regions["INTL"] > 9_000 and regions["APAC_MENA"] > 9_000
    types = Counter(e.event_type for e in canonical)
    assert len(types) >= 6
    planted = sum(1 for e in events if e.extra_attributes.get("near_duplicate"))
    assert 0.06 * 25_000 < planted < 0.10 * 25_000
    platforms = {e.platform_code for e in events}
    assert len(platforms) >= 6


def test_near_duplicates_differ_in_fingerprint_but_share_day_and_region() -> None:
    events = generate_events(3_000, seed=5)
    canonical = prepare(events)
    by_group: dict[int, list] = {}
    for raw, ev in zip(events, canonical):
        by_group.setdefault(raw.extra_attributes["group"], []).append(ev)
    pairs = [g for g in by_group.values() if len(g) > 1]
    assert pairs
    for group in pairs:
        base, *mirrors = group
        assert all(m.fingerprint_hash != base.fingerprint_hash for m in mirrors)
        assert len({e.start_at.date() for e in group}) == 1
        assert len({e.region_group for e in group}) == 1
