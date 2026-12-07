from __future__ import annotations

from datetime import date, datetime, timezone

from src.scraper.fingerprint import canonical_key, event_id_for, fingerprint, host_domain, normalize_title


def test_normalize_title_strips_case_punctuation_and_accents() -> None:
    assert normalize_title("  Café-Hack: AI & ML 2027!! ") == "cafe hack ai ml 2027"


def test_host_domain_extraction() -> None:
    assert host_domain("https://www.Devpost.com/hackathons?x=1") == "devpost.com"
    assert host_domain("lu.ma") == "lu.ma"
    assert host_domain(None) == "unknown"


def test_canonical_key_uses_title_date_and_domain() -> None:
    start = datetime(2027, 1, 8, 22, 0, tzinfo=timezone.utc)
    assert canonical_key("Hack Canada 2027", start, "https://hackcanada.org") == "hack canada 2027|2027-01-08|hackcanada.org"


def test_fingerprint_is_sha256_and_deterministic() -> None:
    a = fingerprint("Hack Canada 2027", date(2027, 1, 8), "hackcanada.org")
    b = fingerprint("HACK  canada 2027!", datetime(2027, 1, 8, 9, tzinfo=timezone.utc), "www.hackcanada.org")
    assert a == b
    assert len(a) == 64 and int(a, 16) >= 0


def test_fingerprint_changes_with_domain_or_date() -> None:
    base = fingerprint("Hack Canada 2027", date(2027, 1, 8), "hackcanada.org")
    assert fingerprint("Hack Canada 2027", date(2027, 1, 9), "hackcanada.org") != base
    assert fingerprint("Hack Canada 2027", date(2027, 1, 8), "devpost.com") != base


def test_event_id_derived_from_fingerprint() -> None:
    digest = fingerprint("X", date(2027, 1, 1), "x.org")
    assert event_id_for(digest) == event_id_for(digest)
    assert event_id_for(digest).version == 5
