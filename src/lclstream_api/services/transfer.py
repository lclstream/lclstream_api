from __future__ import annotations

import logging
import time
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import TYPE_CHECKING, Any

import psik
import psik.web
from aiohttp.web import HTTPForbidden
from lclstreamer.models.parameters import Parameters
from psik import Job, JobManager

from ..adapters.psik.jobs import create_forwarder, create_producer
from ..adapters.store.ports import PortDatabase, PortEntry
from ..config import Config
from ..core.models import (
    CacheMetrics,
    ClientName,
    JobState,
    PortTransition,
    empty_metric,
)
from ..core.transfer import (
    TransferAction,
    TransferSnapshot,
    plan_cancel,
    plan_transition,
)
from ..exceptions import BadRequest, Forbidden, NotFound, ServiceError

if TYPE_CHECKING:
    from ..adapters.store.transfers import XferDatabase

_logger = logging.getLogger(__name__)


class Transfer:
    """Transfer tracks job handles, audit log, and lifecycle snapshot."""

    id: int
    snapshot: TransferSnapshot
    log: list[PortTransition]
    producer_job: Job | None
    forwarder_job: Job | None

    cache_metrics: CacheMetrics

    def __init__(self, id: int, on_complete: Callable | None = None):
        self.id = id
        self.on_complete = on_complete
        self.snapshot = TransferSnapshot()
        self.log = []
        self.producer_job = None
        self.forwarder_job = None
        self.cache_metrics = empty_metric()

        # TODO: setup a timer here

    @property
    def states(self) -> dict[ClientName, JobState]:
        return {
            ClientName.cache: self.snapshot.cache_state,
            ClientName.producer: self.snapshot.producer_state,
        }

    async def _cancel_producer(self) -> None:
        job = self.producer_job
        if job is None or self.snapshot.producer_state.is_final():
            return
        self.snapshot = plan_transition(
            self.snapshot, producer=JobState.canceled
        ).snapshot
        await job.cancel()

    async def _cancel_forwarder(self) -> None:
        job = self.forwarder_job
        if job is None or self.snapshot.cache_state.is_final():
            return
        self.snapshot = plan_transition(self.snapshot, cache=JobState.canceled).snapshot
        await job.cancel()

    async def _run_actions(
        self, actions: tuple[TransferAction, ...], *, finalize: bool
    ) -> None:
        errors: list[Exception] = []
        try:
            for action in actions:
                try:
                    if action == TransferAction.cancel_producer:
                        await self._cancel_producer()
                    elif action == TransferAction.cancel_cache:
                        await self._cancel_forwarder()
                except Exception as exc:
                    errors.append(exc)
        finally:
            if finalize:
                self.done()
        if len(errors) == 1:
            raise errors[0]
        if errors:
            raise ExceptionGroup(f"Transfer({self.id}) cancel actions failed", errors)

    def transition(
        self,
        name: ClientName,
        state: JobState,
        jobndx: int = 0,
        info: str = "",
        job: Job | None = None,
    ) -> Callable[[], Awaitable[None]] | None:
        # TODO: reset timer.
        # TODO: wire up the last timer tick to call self.cancel()
        #       so that naturally terminating jobs ensure on_complete called.

        self.log.append(
            PortTransition(
                time=time.time(), client=name, state=state, jobndx=jobndx, info=info
            )
        )
        prev_state = self.states[name]
        _logger.debug(
            "Transfer(%d) %s: %s -> %s",
            self.id,
            name.value,
            prev_state.value,
            state.value,
        )
        if state == JobState.new:
            assert job is not None
            if name == ClientName.producer:
                self.producer_job = job
            elif name == ClientName.cache:
                self.forwarder_job = job

        prev_snapshot = self.snapshot
        match name:
            case ClientName.cache:
                result = plan_transition(self.snapshot, cache=state)
            case ClientName.producer:
                result = plan_transition(self.snapshot, producer=state)
            case _:
                raise ValueError(f"Unsupported client: {name}")
        self.snapshot = result.snapshot
        # Only the transition that first reaches a final state releases ports,
        # so concurrent/late callbacks can't call done() while cleanup is running.
        should_finalize = (
            not prev_snapshot.state.is_final() and result.snapshot.state.is_final()
        )

        if (
            name == ClientName.producer
            and state == JobState.new
            and TransferAction.cancel_producer in result.actions
        ):
            _logger.error(
                "Transfer(%d): cache is %s at %s",
                self.id,
                self.snapshot.cache_state.value,
                str(self.log[-1]),
            )
        elif name == ClientName.cache and state.is_final():
            if TransferAction.cancel_producer in result.actions:
                _logger.warning(
                    "Transfer(%d): Cache completed while producer is %s - canceling.",
                    self.id,
                    self.snapshot.producer_state.value,
                )
            elif result.snapshot.state == JobState.completed:
                _logger.info("Transfer(%d): Successful completion.", self.id)

        if not result.actions:
            if should_finalize:
                self.done()
            return None

        async def _execute() -> None:
            await self._run_actions(result.actions, finalize=should_finalize)

        return _execute

    def done(self) -> None:
        if self.on_complete:
            self.on_complete()
            self.on_complete = None

    async def cancel_job(self) -> None:
        """Cancel the job associated with this port."""
        if self.snapshot.state.is_final():
            return
        result = plan_cancel(self.snapshot)
        self.snapshot = result.snapshot
        await self._run_actions(result.actions, finalize=True)

    def metrics(self, metric: CacheMetrics):
        self.cache_metrics = metric


async def create_transfer(
    entry: PortEntry,
    request: Parameters,
    mgr: JobManager,
    cfg: Config,
    on_complete: Callable | None,
) -> tuple[Job | Exception, Job | Exception, Transfer | Exception]:
    """Create the transfer.
    Does not start jobs or add to the DB!
    """
    internal_url = entry.internal_url

    # 1. Create the producer job
    producer_spec = create_producer(request, internal_url, cfg)

    #   1a. Persist the job directory to disk.
    try:
        producer_job = await mgr.create(producer_spec)
    except AssertionError as e:
        return e, Exception(), Exception()

    #   1b. Write lclstreamer spec file to the job directory.
    # The caller must ensure request has been thoroughly
    # validated before calling.
    assert producer_job.spec.directory is not None
    # Only write fields that were set: the producer's lclstreamer may be older
    # than the models used here and rejects keys (or lacks defaults) it doesn't know.
    (Path(producer_job.spec.directory) / "lclstreamer.json").write_text(
        request.model_dump_json(indent=2, exclude_unset=True)
    )

    # 2. Create the forwarder job
    forwarder_spec = create_forwarder(entry, cfg)

    #   2a. Persist the forwarder job to disk.
    try:
        forwarder_job = await mgr.create(forwarder_spec)
    except AssertionError as e:
        return producer_job, e, Exception()

    # 3. Create the formal PortEntry structure
    try:
        xfer = Transfer(entry.id, on_complete)
    except Exception as e:
        return producer_job, forwarder_job, e

    #   3a. Record "new" transitions so xfer can cache the job-s.
    for client, job in [
        (ClientName.cache, forwarder_job),
        (ClientName.producer, producer_job),
    ]:
        jobndx = job.history[-1].jobndx
        action = xfer.transition(
            client,
            JobState.new,
            jobndx=jobndx,
            info="ok",
            job=job,
        )
        if action:
            await action()

    return producer_job, forwarder_job, xfer


async def submit_job(job: psik.Job, xfer: Transfer, client: ClientName) -> None:
    try:
        await job.submit()
    except psik.SubmitException as e:
        _logger.error("Transfer(%d) %s submit failed: %s", xfer.id, client.value, e)
        action = xfer.transition(client, JobState.failed, info=str(e))
        if action:
            await action()
    except Exception as e:
        _logger.error(
            "Transfer(%d) %s unexpected submit error: %s", xfer.id, client.value, e
        )
        action = xfer.transition(client, JobState.failed, info=str(e))
        if action:
            await action()


async def apply_transition(
    xfer: Transfer, client: ClientName, state: JobState, jobndx: int, info: str
) -> None:
    action = xfer.transition(client, state, jobndx, info)
    if action:
        await action()


# TODO: move join/filter/sort/pagination into repo.list_transfers once
# PortDatabase and XferDatabase are unified in SQLAlchemy.
def list_transfers(
    db: XferDatabase,
    ports: PortDatabase,
    user: str,
    *,
    index: int = 0,
    limit: int | None = None,
    state: JobState | None = None,
) -> list[tuple[PortEntry, Transfer]]:
    out: list[tuple[PortEntry, Transfer]] = []
    for transfer_id, entry in ports.items():
        if entry.user != user:
            continue
        try:
            xfer = db[transfer_id]
        except KeyError:
            continue
        if state is not None and state != xfer.states[ClientName.cache]:
            continue
        out.append((entry, xfer))

    out.sort(key=lambda pair: -float(pair[0].id))
    if index > 0:
        out = out[index:]
    if limit is not None:
        out = out[:limit]
    return out


# TODO: drops ports/cfg/mgr/schedule once CacheBackend, ProducerBackend,
# and SQLAlchemy repo replace the psik/dict wiring
async def start_transfer(
    db: XferDatabase,
    ports: PortDatabase,
    cfg: Config,
    mgr: JobManager,
    user: str,
    request: Parameters,
    *,
    schedule: Callable[..., Any],
) -> tuple[PortEntry, Transfer]:
    try:
        entry = ports.create(user)
    except RuntimeError:
        _logger.error("Out of ports.")
        raise ServiceError("Out of ports.") from None

    def on_complete():
        return ports.delete(entry.id)

    try:
        producer_job, forwarder_job, xfer = await create_transfer(
            entry, request, mgr, cfg, on_complete
        )
    except Exception:
        on_complete()
        raise

    if isinstance(producer_job, Exception):
        on_complete()
        raise BadRequest(f"Error creating producer job: {producer_job}")
    if producer_job.spec.directory is None:
        on_complete()
        raise ServiceError("Error creating producer job directory.")

    if isinstance(forwarder_job, Exception):
        on_complete()
        raise BadRequest(f"Error creating forwarder job: {forwarder_job}")
    if forwarder_job.spec.directory is None:
        on_complete()
        raise ServiceError("Error creating forwarder job directory.")

    if isinstance(xfer, Exception):
        on_complete()
        raise BadRequest(f"Error creating port pair: {xfer}")

    db.add(entry.id, xfer)
    schedule(submit_job, forwarder_job, xfer, ClientName.cache)
    schedule(submit_job, producer_job, xfer, ClientName.producer)
    return entry, xfer


def get_transfer(
    db: XferDatabase,
    ports: PortDatabase,
    user: str,
    transfer_id: int,
) -> tuple[PortEntry, Transfer]:
    try:
        xfer = db[transfer_id]
        entry = ports[transfer_id]
    except KeyError:
        raise NotFound("Transfer is not active.") from None
    # TODO: returning 403 vs 404 reveals transfer existence to non-owners;
    # keep 403 for now to preserve existing behavior.
    if entry.user != user:
        raise Forbidden("Access denied.")
    return entry, xfer


def cancel_transfer(
    db: XferDatabase,
    ports: PortDatabase,
    user: str,
    transfer_id: int,
    *,
    schedule: Callable[..., Any],
) -> None:
    _, xfer = get_transfer(db, ports, user, transfer_id)
    schedule(xfer.cancel_job)


# TODO: move psik HMAC verification into adapters/psik/ so services/transfer
# has no psik dependency
def handle_callback(
    db: XferDatabase,
    client: ClientName,
    cb: psik.Callback,
    *,
    body: str,
    signature: str | None,
    schedule: Callable[..., Any],
) -> None:
    try:
        xfer, job = db.lookup_job(client, cb.jobid)
    except KeyError:
        raise NotFound("Job not found.") from None
    if job is None:
        raise NotFound("Job not found.")

    if job.spec.cb_secret:
        if signature is None:
            raise Forbidden("x-hub-signature-256 header is missing!")
        try:
            psik.web.verify_signature(
                body, job.spec.cb_secret.get_secret_value(), signature
            )
        except HTTPForbidden as exc:
            # TODO: avoid returning internal verification detail once behavior changes are allowed.
            raise Forbidden(exc.reason) from exc

    schedule(apply_transition, xfer, client, JobState(cb.state), cb.jobndx, cb.info)
