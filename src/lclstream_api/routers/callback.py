from typing import Annotated

import psik
from fastapi import APIRouter, BackgroundTasks, Header, Request
from svcs.fastapi import DepContainer

from ..adapters.store.transfers import XferDatabase
from ..core.models import ClientName
from ..services import transfer as transfer_svc

# TODO: declare responses={403, 404} for signature failures and unknown jobs.
callback = APIRouter(responses={401: {"description": "Unauthorized"}})


@callback.post("/producer")
async def producer_callback(
    cb: psik.Callback,
    services: DepContainer,
    request: Request,
    bg_tasks: BackgroundTasks,
    x_hub_signature_256: Annotated[str | None, Header()] = None,
) -> bool:
    db = await services.aget(XferDatabase)
    body = (await request.body()).decode("utf-8")
    transfer_svc.handle_callback(
        db,
        ClientName.producer,
        cb,
        body=body,
        signature=x_hub_signature_256,
        schedule=bg_tasks.add_task,
    )
    return True


@callback.post("/forwarder")
async def forwarder_callback(
    cb: psik.Callback,
    services: DepContainer,
    request: Request,
    bg_tasks: BackgroundTasks,
    x_hub_signature_256: Annotated[str | None, Header()] = None,
) -> bool:
    db = await services.aget(XferDatabase)
    body = (await request.body()).decode("utf-8")
    transfer_svc.handle_callback(
        db,
        ClientName.cache,
        cb,
        body=body,
        signature=x_hub_signature_256,
        schedule=bg_tasks.add_task,
    )
    return True
