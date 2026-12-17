import psik
from fastapi import APIRouter, BackgroundTasks
from lclstream_api.lclstreamer_param import Parameters
from svcs.fastapi import DepContainer

from ..adapters.store.ports import PortDatabase
from ..adapters.store.transfers import XferDatabase
from ..auth.current_user import CurrentUser
from ..config import Config
from ..core.enums import JobState
from ..core.models import ClientName
from ..services import transfer as transfer_svc
from .schemas import TransferInfo, TransferStatus

transfers = APIRouter(responses={401: {"description": "Unauthorized"}})


@transfers.get("/", include_in_schema=False)
@transfers.get("")
async def list_transfers(
    services: DepContainer,
    user: CurrentUser,
    index: int = 0,
    limit: int | None = None,
    state: JobState | None = None,
) -> list[TransferStatus]:
    """
    Get information about transfers owned by the authenticated user.

      - index: the index of the last transfer info to retrieve
               Items are sorted by time, so index 0 is the most recent.
      - limit: (optional) how many TransferStatus-s to retrieve
      - state: (optional) filter by job state
    """
    db, ports = await services.aget(XferDatabase, PortDatabase)
    items = transfer_svc.list_transfers(
        db, ports, user, index=index, limit=limit, state=state
    )
    out = []
    for entry, xfer in items:
        last = xfer.log[-1]
        out.append(
            TransferStatus(
                id=entry.id,
                url=entry.external_url,
                user=entry.user,
                time=last.time,
                jobndx=last.jobndx,
                state=xfer.states[ClientName.cache],
                info=last.info,
            )
        )
    return out


# TODO: declare responses={400, 500} (or 502/503 once error mapping is updated).
@transfers.post("/", include_in_schema=False)
@transfers.post("")
async def new_transfer(
    request: Parameters,
    services: DepContainer,
    bg_tasks: BackgroundTasks,
    user: CurrentUser,
) -> TransferStatus:
    """
    Submit a transfer to run ASAP.

    If successful this will return the transfer id created.
    """

    # 0. TODO: any additional validation of request/user goes here.
    # e.g. user can access requested dataset and has permissions to
    # start lclstreamer on psana

    db, ports, cfg, mgr = await services.aget(
        XferDatabase, PortDatabase, Config, psik.JobManager
    )
    entry, xfer = await transfer_svc.start_transfer(
        db, ports, cfg, mgr, user, request, schedule=bg_tasks.add_task
    )

    last = xfer.log[-1]
    return TransferStatus(
        id=entry.id,
        url=entry.external_url,
        user=entry.user,
        time=last.time,
        jobndx=last.jobndx,
        state=last.state,
        info=last.info,
    )


# TODO: declare responses={403, 404} on /{id} routes for OpenAPI visibility.
@transfers.get("/{id}")
async def get_transfer(
    id: int, services: DepContainer, user: CurrentUser
) -> TransferInfo:
    """Read job
    - id: The transfer ID

    Returns information associated with this transfer.
    """
    db, ports = await services.aget(XferDatabase, PortDatabase)
    entry, xfer = transfer_svc.get_transfer(db, ports, user, id)
    return TransferInfo(user=entry.user, log=xfer.log, metrics=xfer.cache_metrics)


# TODO: declare responses={403, 404} on /{id} routes for OpenAPI visibility.
@transfers.delete("/{id}")
async def cancel_transfer(
    id: int, bg_tasks: BackgroundTasks, services: DepContainer, user: CurrentUser
) -> None:
    db, ports = await services.aget(XferDatabase, PortDatabase)
    transfer_svc.cancel_transfer(db, ports, user, id, schedule=bg_tasks.add_task)
