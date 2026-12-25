from __future__ import annotations

import uuid

import pytest

from src.config import COORDINATOR, REGION_APAC_MENA, REGION_INTL, SHARD_APAC_MENA, SHARD_INTL
from src.db.pools import connection
from src.db.two_phase import (
    CoordinatorCrash,
    IdempotencyMismatchError,
    SimulatedCrash,
    TransferError,
    TransferInProgressError,
    TwoPhaseCommitManager,
)
from src.scraper.etl import IngestionCoordinator, prepare


@pytest.fixture
async def apac_event(cluster, make_event, token) -> uuid.UUID:
    event = prepare([make_event(f"2PC Probe Lahore {token}", tags=["pytest", "two-phase", f"pytest-{token}"])])[0]
    await IngestionCoordinator(cluster).ingest_events([event], "pytest", audit=False)
    return event.event_id


async def _where(event_id: uuid.UUID) -> dict[str, tuple[int, int]]:
    found = {}
    for node in (SHARD_INTL, SHARD_APAC_MENA):
        async with connection(node) as conn:
            events = await conn.fetchval("SELECT count(*) FROM events WHERE event_id = $1", event_id)
            tags = await conn.fetchval("SELECT count(*) FROM event_tags WHERE event_id = $1", event_id)
            found[node] = (events, tags)
    return found


async def _decision(gid: str) -> str | None:
    async with connection(COORDINATOR) as conn:
        return await conn.fetchval("SELECT decision FROM dtx_log WHERE gid = $1", gid)


async def _assert_no_prepared() -> None:
    assert await TwoPhaseCommitManager().in_doubt() == {SHARD_INTL: [], SHARD_APAC_MENA: []}


async def test_transfer_commits_atomically(apac_event) -> None:
    manager = TwoPhaseCommitManager()
    result = await manager.transfer(apac_event, REGION_INTL)
    assert result.status == "committed" and result.tags_moved == 3
    assert await _where(apac_event) == {SHARD_INTL: (1, 3), SHARD_APAC_MENA: (0, 0)}
    assert await _decision(result.gid) == "commit"
    async with connection(COORDINATOR) as conn:
        region = await conn.fetchval("SELECT region_group FROM events WHERE event_id = $1", apac_event)
    assert region == REGION_INTL
    back = await manager.transfer(apac_event, REGION_APAC_MENA)
    assert back.status == "committed"
    assert await _where(apac_event) == {SHARD_INTL: (0, 0), SHARD_APAC_MENA: (1, 3)}
    await _assert_no_prepared()


@pytest.mark.parametrize("failure", ["before_prepare", "after_prepare_source", "after_prepare_all"])
async def test_simulated_crash_rolls_back_everywhere(apac_event, failure: str) -> None:
    manager = TwoPhaseCommitManager()
    with pytest.raises(SimulatedCrash):
        await manager.transfer(apac_event, REGION_INTL, fail_at=failure)
    assert await _where(apac_event) == {SHARD_INTL: (0, 0), SHARD_APAC_MENA: (1, 3)}
    await _assert_no_prepared()
    async with connection(COORDINATOR) as conn:
        decision = await conn.fetchval(
            "SELECT decision FROM dtx_log WHERE event_id = $1 ORDER BY created_at DESC LIMIT 1", apac_event
        )
    assert decision == "abort"


async def test_coordinator_crash_after_decision_is_recovered(apac_event) -> None:
    manager = TwoPhaseCommitManager()
    with pytest.raises(CoordinatorCrash):
        await manager.transfer(apac_event, REGION_INTL, fail_at="after_decision")
    pending = await manager.in_doubt()
    assert len(pending[SHARD_INTL]) == 1 and len(pending[SHARD_APAC_MENA]) == 1
    gid = pending[SHARD_INTL][0]
    assert await _decision(gid) == "commit"
    actions = await manager.recover()
    assert {(a["node"], a["action"]) for a in actions} == {(SHARD_INTL, "commit"), (SHARD_APAC_MENA, "commit")}
    assert await _where(apac_event) == {SHARD_INTL: (1, 3), SHARD_APAC_MENA: (0, 0)}
    await _assert_no_prepared()


async def test_orphan_prepared_transaction_is_presumed_aborted(apac_event) -> None:
    gid = f"eg_{uuid.uuid4().hex}"
    async with connection(SHARD_APAC_MENA) as conn:
        await conn.execute("BEGIN")
        await conn.execute("DELETE FROM events WHERE event_id = $1", apac_event)
        await conn.execute(f"PREPARE TRANSACTION '{gid}'")
    manager = TwoPhaseCommitManager()
    assert gid in (await manager.in_doubt())[SHARD_APAC_MENA]
    actions = await manager.recover()
    assert {"node": SHARD_APAC_MENA, "gid": gid, "action": "rollback"} in actions
    assert await _where(apac_event) == {SHARD_INTL: (0, 0), SHARD_APAC_MENA: (1, 3)}
    await _assert_no_prepared()


async def test_transfer_validation(apac_event) -> None:
    manager = TwoPhaseCommitManager()
    with pytest.raises(TransferError):
        await manager.transfer(apac_event, REGION_APAC_MENA)
    with pytest.raises(LookupError):
        await manager.transfer(uuid.uuid4(), REGION_INTL)
    with pytest.raises(ValueError):
        await manager.transfer(apac_event, "EU")


async def test_max_prepared_transactions_enabled() -> None:
    for node in (COORDINATOR, SHARD_INTL, SHARD_APAC_MENA):
        async with connection(node) as conn:
            assert await conn.fetchval("SHOW max_prepared_transactions") == "64"


async def test_pooled_transfer_and_abort_keeps_pool_healthy(cluster, apac_event) -> None:
    manager = TwoPhaseCommitManager(cluster=cluster)
    for fail_at in ("before_prepare", "after_prepare_source", "after_prepare_all"):
        with pytest.raises(SimulatedCrash):
            await manager.transfer(apac_event, REGION_INTL, fail_at=fail_at)
    # Pool connections must be clean (not stuck in a transaction) and reusable
    result = await manager.transfer(apac_event, REGION_INTL)
    assert result.status == "committed" and result.tags_moved == 3
    assert await _where(apac_event) == {SHARD_INTL: (1, 3), SHARD_APAC_MENA: (0, 0)}
    await _assert_no_prepared()


async def test_transfer_idempotency_replay_mismatch_and_in_doubt(cluster, apac_event, token) -> None:
    manager = TwoPhaseCommitManager(cluster=cluster)
    key = f"idem-{token}-1"
    first = await manager.transfer(apac_event, REGION_INTL, idempotency_key=key)
    replay = await manager.transfer(apac_event, REGION_INTL, idempotency_key=key)
    assert replay.gid == first.gid
    assert replay.status == "committed"
    assert replay.tags_moved == first.tags_moved

    with pytest.raises(IdempotencyMismatchError):
        await manager.transfer(apac_event, REGION_APAC_MENA, idempotency_key=key)

    in_doubt_key = f"idem-{token}-2"
    with pytest.raises(CoordinatorCrash):
        await manager.transfer(apac_event, REGION_APAC_MENA, fail_at="after_decision", idempotency_key=in_doubt_key)
    with pytest.raises(TransferInProgressError):
        await manager.transfer(apac_event, REGION_APAC_MENA, idempotency_key=in_doubt_key)
    actions = await manager.recover(min_age_seconds=0.0)
    assert actions
    after_recover = await manager.transfer(apac_event, REGION_APAC_MENA, idempotency_key=in_doubt_key)
    assert after_recover.status == "committed"
    await _assert_no_prepared()


async def test_recover_respects_min_age_seconds(cluster, apac_event) -> None:
    manager = TwoPhaseCommitManager(cluster=cluster)
    with pytest.raises(CoordinatorCrash):
        await manager.transfer(apac_event, REGION_INTL, fail_at="after_decision")
    # Freshly prepared transaction should not be swept when min_age_seconds is large
    assert await manager.recover(min_age_seconds=3600.0) == []
    # Immediate recovery resolves it
    actions = await manager.recover(min_age_seconds=0.0)
    assert len(actions) == 2
    await _assert_no_prepared()
