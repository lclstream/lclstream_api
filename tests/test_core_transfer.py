from itertools import product

import pytest

from lclstream_api.core.enums import JobState
from lclstream_api.core.transfer import (
    TransferAction,
    TransferSnapshot,
    can_transition,
    plan_cancel,
    plan_transition,
)

ALL_SNAPSHOTS = [
    TransferSnapshot(state=state, cache_state=cache, producer_state=producer)
    for state, cache, producer in product(JobState, JobState, JobState)
]
OBSERVATIONS: list[JobState | None] = [None, *JobState]


def test_exhaustive_transition_invariants():
    """Every (snapshot, cache, producer) observation preserves monotonicity and action safety."""
    for snap in ALL_SNAPSHOTS:
        for cache, producer in product(OBSERVATIONS, OBSERVATIONS):
            res = plan_transition(snap, cache=cache, producer=producer)
            nxt = res.snapshot

            assert nxt.state == snap.state or can_transition(snap.state, nxt.state), (
                f"illegal transfer transition {snap.state} -> {nxt.state} "
                f"from {snap} on (cache={cache}, producer={producer})"
            )

            if snap.state.is_final():
                assert nxt.state == snap.state

            if snap.cache_state.is_final():
                assert nxt.cache_state == snap.cache_state
            if snap.producer_state.is_final():
                assert nxt.producer_state == snap.producer_state

            if TransferAction.cancel_producer in res.actions:
                assert not nxt.producer_state.is_final()
            if TransferAction.cancel_cache in res.actions:
                assert not nxt.cache_state.is_final()


def test_exhaustive_cancel_invariants():
    """plan_cancel is monotonic, idempotent on finals, and never cancels final jobs."""
    for snap in ALL_SNAPSHOTS:
        res = plan_cancel(snap)
        nxt = res.snapshot

        assert nxt.state == snap.state or can_transition(snap.state, nxt.state)

        if snap.state.is_final():
            assert nxt == snap
            assert res.actions == ()
        else:
            assert nxt.state == JobState.canceled
            assert (TransferAction.cancel_producer in res.actions) == (
                not snap.producer_state.is_final()
            )
            assert (TransferAction.cancel_cache in res.actions) == (
                not snap.cache_state.is_final()
            )

            second = plan_cancel(nxt)
            assert second.snapshot == nxt
            assert second.actions == ()


def test_happy_path_v1_producer_completion_stops_cache():
    snap = TransferSnapshot()

    res = plan_transition(snap, cache=JobState.queued)
    assert res.snapshot.state == JobState.queued
    assert res.actions == ()

    res = plan_transition(res.snapshot, cache=JobState.active)
    assert res.snapshot.state == JobState.queued
    assert res.actions == ()

    res = plan_transition(res.snapshot, producer=JobState.active)
    assert res.snapshot.state == JobState.active
    assert res.actions == ()

    # Lagging queued notification does not regress active -> queued.
    res = plan_transition(res.snapshot, cache=JobState.queued)
    assert res.snapshot.state == JobState.active

    # v1 behavior: producer completion completes transfer and stops cache.
    res = plan_transition(res.snapshot, producer=JobState.completed)
    assert res.snapshot.state == JobState.completed
    assert res.actions == (TransferAction.cancel_cache,)

    # Canceling the cache afterward does not flip completed -> failed.
    res = plan_transition(res.snapshot, cache=JobState.canceled)
    assert res.snapshot.state == JobState.completed
    assert res.snapshot.cache_state == JobState.canceled
    assert res.actions == ()


def test_cache_failure_blocks_failed_to_completed_race():
    snap = TransferSnapshot(
        state=JobState.active,
        cache_state=JobState.active,
        producer_state=JobState.active,
    )

    res = plan_transition(snap, cache=JobState.failed)
    assert res.snapshot.state == JobState.failed
    assert res.actions == (TransferAction.cancel_producer,)

    # Producer finishing before cancel lands must not overwrite failed -> completed.
    res = plan_transition(res.snapshot, producer=JobState.completed)
    assert res.snapshot.state == JobState.failed
    assert res.snapshot.producer_state == JobState.completed
    assert res.actions == ()


def test_startup_race_cache_final_before_producer_registers():
    snap = TransferSnapshot()

    res = plan_transition(snap, cache=JobState.failed)
    assert res.snapshot.state == JobState.failed
    assert res.actions == (TransferAction.cancel_producer,)

    # Producer registers `new` after cache already failed: stay failed and cancel it.
    res = plan_transition(res.snapshot, producer=JobState.new)
    assert res.snapshot.state == JobState.failed
    assert res.actions == (TransferAction.cancel_producer,)


@pytest.mark.parametrize("failure_state", [JobState.failed, JobState.canceled])
def test_external_producer_termination_fails_transfer(failure_state):
    snap = TransferSnapshot(
        state=JobState.active,
        cache_state=JobState.active,
        producer_state=JobState.active,
    )

    res = plan_transition(snap, producer=failure_state)
    assert res.snapshot.state == JobState.failed
    assert res.actions == (TransferAction.cancel_cache,)


def test_late_callback_ignored_once_client_job_is_final():
    snap = TransferSnapshot(
        state=JobState.canceled,
        cache_state=JobState.canceled,
        producer_state=JobState.canceled,
    )

    res = plan_transition(snap, cache=JobState.active)
    assert res.snapshot == snap
    assert res.actions == ()
