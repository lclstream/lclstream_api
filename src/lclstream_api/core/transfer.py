from enum import StrEnum

from pydantic import BaseModel, ConfigDict

from .enums import JobState

_LEGAL_TRANSITIONS: dict[JobState, frozenset[JobState]] = {
    JobState.new: frozenset(
        {
            JobState.queued,
            JobState.active,
            JobState.completed,
            JobState.failed,
            JobState.canceled,
        }
    ),
    JobState.queued: frozenset(
        {
            JobState.active,
            JobState.completed,
            JobState.failed,
            JobState.canceled,
        }
    ),
    JobState.active: frozenset(
        {
            JobState.completed,
            JobState.failed,
            JobState.canceled,
        }
    ),
    # Final states are absorbing and have no out-edges.
}


def can_transition(current: JobState, target: JobState) -> bool:
    return target in _LEGAL_TRANSITIONS.get(current, frozenset())


class TransferAction(StrEnum):
    cancel_producer = "cancel_producer"
    cancel_cache = "cancel_cache"


class TransferSnapshot(BaseModel):
    """Frozen point-in-time transfer state and its child job states."""

    model_config = ConfigDict(frozen=True)

    state: JobState = JobState.new
    cache_state: JobState = JobState.new
    producer_state: JobState = JobState.new


class TransitionResult(BaseModel):
    model_config = ConfigDict(frozen=True)

    snapshot: TransferSnapshot
    actions: tuple[TransferAction, ...] = ()


def _decide_state(
    current: JobState, *, cache: JobState, producer: JobState
) -> JobState:
    """Compute the next transfer state from the current state and child job states."""
    if current.is_final():
        return current

    if cache in (JobState.failed, JobState.canceled):
        return JobState.failed

    if producer in (JobState.failed, JobState.canceled):
        return JobState.failed

    if cache == JobState.completed and producer != JobState.completed:
        return JobState.failed

    # TODO(v2): stay active while cache drains; complete only when cache == completed.
    if producer == JobState.completed:
        return JobState.completed

    if cache == JobState.active and producer == JobState.active:
        return JobState.active

    if current == JobState.active:
        return JobState.active

    if cache != JobState.new or producer != JobState.new:
        return JobState.queued

    return current


def _required_actions(
    state: JobState, *, cache: JobState, producer: JobState
) -> tuple[TransferAction, ...]:
    """Return the idempotent cancellation actions required for `state`."""
    if not state.is_final():
        return ()

    actions: list[TransferAction] = []
    if not producer.is_final():
        actions.append(TransferAction.cancel_producer)
    if not cache.is_final():
        actions.append(TransferAction.cancel_cache)
    return tuple(actions)


def _merge_job_state(current: JobState, observed: JobState | None) -> JobState:
    if observed is None or current.is_final():
        return current
    return observed


def plan_transition(
    snapshot: TransferSnapshot,
    *,
    cache: JobState | None = None,
    producer: JobState | None = None,
) -> TransitionResult:
    """Compute the next snapshot and actions for observed cache/producer states."""
    next_cache = _merge_job_state(snapshot.cache_state, cache)
    next_producer = _merge_job_state(snapshot.producer_state, producer)
    next_state = _decide_state(snapshot.state, cache=next_cache, producer=next_producer)
    actions = _required_actions(next_state, cache=next_cache, producer=next_producer)
    return TransitionResult(
        snapshot=TransferSnapshot(
            state=next_state,
            cache_state=next_cache,
            producer_state=next_producer,
        ),
        actions=actions,
    )


def plan_cancel(snapshot: TransferSnapshot) -> TransitionResult:
    """Compute the next snapshot and actions for a user cancellation; idempotent on finals."""
    if snapshot.state.is_final():
        return TransitionResult(snapshot=snapshot)

    actions = _required_actions(
        JobState.canceled,
        cache=snapshot.cache_state,
        producer=snapshot.producer_state,
    )
    return TransitionResult(
        snapshot=TransferSnapshot(
            state=JobState.canceled,
            cache_state=snapshot.cache_state,
            producer_state=snapshot.producer_state,
        ),
        actions=actions,
    )
