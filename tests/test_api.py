from __future__ import annotations

import asyncio

import httpx

from src.config import SHARD_APAC_MENA, SHARD_INTL, get_settings
from src.scraper.etl import IngestionCoordinator, prepare


async def test_dashboard_served(api_client) -> None:
    response = await api_client.get("/")
    assert response.status_code == 200
    assert "EventGrid" in response.text and "<script>" in response.text


async def test_events_skips_explain_by_default(api_client) -> None:
    body = (await api_client.get("/events", params={"region_group": "APAC_MENA", "limit": 3})).json()
    assert body["count"] == 3
    assert body["query_plan_summary"] is None
    tags_body = (await api_client.get("/analytics/trending-tags", params={"limit": 3})).json()
    assert len(tags_body["tags"]) == 3
    assert tags_body["query_plan_summary"] is None


async def test_events_region_filter_reports_pruned_shard(api_client) -> None:
    response = await api_client.get(
        "/events", params={"region_group": "APAC_MENA", "event_type": "hackathon", "limit": 5, "explain": True}
    )
    body = response.json()
    assert response.status_code == 200
    assert body["count"] == 5
    assert all(e["region_group"] == "APAC_MENA" and e["event_type"] == "hackathon" for e in body["events"])
    assert body["query_plan_summary"]["shards_scanned"] == [SHARD_APAC_MENA]
    assert body["query_plan_summary"]["shards_pruned"] == [SHARD_INTL]


async def test_events_without_region_scans_both(api_client) -> None:
    body = (await api_client.get("/events", params={"limit": 3, "explain": True})).json()
    assert sorted(body["query_plan_summary"]["shards_scanned"]) == sorted([SHARD_INTL, SHARD_APAC_MENA])


async def test_events_tag_and_search_filters(api_client, cluster, make_event, token) -> None:
    await IngestionCoordinator(cluster).ingest_events(
        prepare([make_event(f"Searchable Probe {token}", country="Germany", tags=["pytest", f"pytest-{token}"])]),
        "pytest",
        audit=False,
    )
    by_tag = (await api_client.get("/events", params={"tag": f"pytest-{token}", "explain": True})).json()
    assert [e["title"] for e in by_tag["events"]] == [f"Searchable Probe {token}"]
    assert all("event_tags" in sql for sql in by_tag["query_plan_summary"]["remote_sql"])
    by_q = (await api_client.get("/events", params={"q": f"probe {token}", "region_group": "INTL", "explain": True})).json()
    assert by_q["count"] == 1 and by_q["query_plan_summary"]["shards_scanned"] == [SHARD_INTL]


async def test_events_explain_analyze_and_plan(api_client) -> None:
    body = (await api_client.get("/events", params={"region_group": "INTL", "analyze": True, "include_plan": True, "limit": 2})).json()
    assert body["query_plan_summary"]["execution_ms"] >= 0
    assert "Plan" in body["plan"]


async def test_events_from_read_replica(api_client) -> None:
    ok = await api_client.get("/events", params={"region_group": "APAC_MENA", "source": "replica", "limit": 3})
    assert ok.status_code == 200 and ok.json()["served_by"] == "read_replica" and ok.json()["count"] == 3
    bad = await api_client.get("/events", params={"region_group": "INTL", "source": "replica"})
    assert bad.status_code == 400


async def test_events_validation(api_client) -> None:
    assert (await api_client.get("/events", params={"region_group": "EU"})).status_code == 422
    assert (await api_client.get("/events", params={"limit": 0})).status_code == 422


async def test_trending_tags(api_client) -> None:
    body = (await api_client.get("/analytics/trending-tags", params={"limit": 5, "explain": True})).json()
    assert len(body["tags"]) == 5
    assert all(t["events"] == t["intl"] + t["apac_mena"] for t in body["tags"])
    assert body["tags"][0]["events"] >= body["tags"][-1]["events"]
    assert len(body["query_plan_summary"]["remote_sql"]) == 2
    scoped = (await api_client.get("/analytics/trending-tags", params={"region_group": "INTL", "explain": True})).json()
    assert scoped["query_plan_summary"]["shards_scanned"] == [SHARD_INTL]
    assert all(t["apac_mena"] == 0 for t in scoped["tags"])


async def test_transfer_region_endpoint(api_client, cluster, make_event, token) -> None:
    event = prepare([make_event(f"API Transfer Probe {token}")])[0]
    await IngestionCoordinator(cluster).ingest_events([event], "pytest", audit=False)
    moved = await api_client.post("/events/transfer-region", json={"event_id": str(event.event_id), "target_region": "INTL"})
    assert moved.status_code == 200 and moved.json()["status"] == "committed"
    same = await api_client.post("/events/transfer-region", json={"event_id": str(event.event_id), "target_region": "INTL"})
    assert same.status_code == 409
    aborted = await api_client.post(
        "/events/transfer-region",
        json={"event_id": str(event.event_id), "target_region": "APAC_MENA", "simulate_failure": "after_prepare_source"},
    )
    assert aborted.status_code == 409 and aborted.json()["event_region_after_abort"] == "INTL"
    in_doubt = await api_client.post(
        "/events/transfer-region",
        json={"event_id": str(event.event_id), "target_region": "APAC_MENA", "simulate_failure": "after_decision"},
    )
    assert in_doubt.status_code == 202 and in_doubt.json()["status"] == "in_doubt"
    recovered = (await api_client.post("/cluster/recover")).json()
    assert {a["action"] for a in recovered["actions"]} == {"commit"}
    located = (await api_client.get("/events", params={"q": f"Transfer Probe {token}"})).json()
    assert located["events"][0]["region_group"] == "APAC_MENA"
    missing = await api_client.post(
        "/events/transfer-region", json={"event_id": "00000000-0000-0000-0000-000000000000", "target_region": "INTL"}
    )
    assert missing.status_code == 404


async def test_cluster_health(api_client) -> None:
    body = (await api_client.get("/cluster/health")).json()
    assert body["status"] == "healthy" and body["nodes_up"] == 5
    nodes = {n["node"]: n for n in body["nodes"]}
    assert nodes["read_replica"]["in_recovery"] is True
    assert nodes["shard_apac_mena"]["replication"][0]["state"] == "streaming"
    assert body["replication_lag_bytes"] is not None
    assert all(s["active"] for s in nodes["shard_intl"]["subscriptions"])
    assert body["scrape_audit_logs"] and "target_domain" in body["scrape_audit_logs"][0]


async def test_transfer_idempotency_header_replay_and_mismatch(api_client, cluster, make_event, token) -> None:
    event = prepare([make_event(f"API Idem Probe {token}")])[0]
    await IngestionCoordinator(cluster).ingest_events([event], "pytest", audit=False)
    headers = {"Idempotency-Key": f"http-idem-{token}"}
    first = await api_client.post(
        "/events/transfer-region", json={"event_id": str(event.event_id), "target_region": "INTL"}, headers=headers
    )
    assert first.status_code == 200
    replay = await api_client.post(
        "/events/transfer-region", json={"event_id": str(event.event_id), "target_region": "INTL"}, headers=headers
    )
    assert replay.status_code == 200 and replay.json()["gid"] == first.json()["gid"]
    mismatch = await api_client.post(
        "/events/transfer-region", json={"event_id": str(event.event_id), "target_region": "APAC_MENA"}, headers=headers
    )
    assert mismatch.status_code == 422


async def test_background_recovery_sweeper_resolves_in_doubt(monkeypatch, cluster, make_event, token) -> None:
    from src.api.main import app

    monkeypatch.setenv("EVENTGRID_RECOVERY_INTERVAL_S", "0.15")
    monkeypatch.setenv("EVENTGRID_RECOVERY_MIN_AGE_S", "0.05")
    get_settings.cache_clear()
    try:
        event = prepare([make_event(f"Sweeper Probe {token}")])[0]
        await IngestionCoordinator(cluster).ingest_events([event], "pytest", audit=False)
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://eventgrid.test") as client:
                in_doubt = await client.post(
                    "/events/transfer-region",
                    json={"event_id": str(event.event_id), "target_region": "INTL", "simulate_failure": "after_decision"},
                )
                assert in_doubt.status_code == 202
                for _ in range(25):
                    pending = await app.state.tpc.in_doubt()
                    if not any(pending.values()):
                        break
                    await asyncio.sleep(0.1)
                assert await app.state.tpc.in_doubt() == {SHARD_INTL: [], SHARD_APAC_MENA: []}
                located = (await client.get("/events", params={"q": f"Sweeper Probe {token}"})).json()
                assert located["events"][0]["region_group"] == "INTL"
    finally:
        monkeypatch.delenv("EVENTGRID_RECOVERY_INTERVAL_S", raising=False)
        monkeypatch.delenv("EVENTGRID_RECOVERY_MIN_AGE_S", raising=False)
        get_settings.cache_clear()


async def test_admin_endpoints_enforce_api_key_when_configured(monkeypatch, cluster, make_event, token) -> None:
    from src.api.main import app

    monkeypatch.setenv("EVENTGRID_ADMIN_API_KEY", "super-secret-key")
    get_settings.cache_clear()
    try:
        event = prepare([make_event(f"Auth Probe {token}")])[0]
        await IngestionCoordinator(cluster).ingest_events([event], "pytest", audit=False)
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://eventgrid.test") as client:
                # Read endpoints stay open
                assert (await client.get("/events", params={"limit": 1})).status_code == 200
                assert (await client.get("/cluster/health")).status_code == 200
                # Missing / wrong key rejected with 401
                assert (await client.post("/cluster/recover")).status_code == 401
                assert (await client.post("/cluster/recover", headers={"X-API-Key": "wrong"})).status_code == 401
                assert (
                    await client.post(
                        "/events/transfer-region",
                        json={"event_id": str(event.event_id), "target_region": "INTL"},
                    )
                ).status_code == 401
                # Valid X-API-Key and Bearer token succeed
                ok_recover = await client.post("/cluster/recover", headers={"X-API-Key": "super-secret-key"})
                assert ok_recover.status_code == 200
                ok_move = await client.post(
                    "/events/transfer-region",
                    json={"event_id": str(event.event_id), "target_region": "INTL"},
                    headers={"Authorization": "Bearer super-secret-key"},
                )
                assert ok_move.status_code == 200
    finally:
        monkeypatch.delenv("EVENTGRID_ADMIN_API_KEY", raising=False)
        get_settings.cache_clear()
